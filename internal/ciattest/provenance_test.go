package ciattest

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

const webhook = "https://ci.example.invalid/webhook"
const token = "synthetic-fixture-read-token"

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func nonce(ch byte) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat(string(ch), 32)))
}
func fixture() (Origin, map[string]any, map[string]any, map[string]any) {
	now := time.Now().UTC()
	o := Origin{"owner", "owner/repo", "9007199254740993", "1234", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", nonce('n'), now.Add(-time.Second), now.Add(4 * time.Minute)}
	h := map[string]any{"id": int64(1234), "active": true, "events": []string{"workflow_run"}, "config": map[string]any{"url": webhook, "content_type": "json", "insecure_ssl": "0"}}
	a := map[string]any{"id": int64(999), "guid": o.GUID, "delivered_at": o.ReceivedAt.Add(-time.Millisecond), "redelivery": false, "status_code": 202, "event": "workflow_run", "action": "completed", "repository_id": int64(9007199254740993)}
	d := map[string]any{}
	for k, v := range a {
		d[k] = v
	}
	d["url"] = webhook
	d["request"] = map[string]any{"payload": map[string]any{"ignoredFixture": "not retained"}}
	d["response"] = map[string]any{"headers": map[string]string{"X-Live-Actions-Ci-Receipt": o.Nonce}}
	return o, h, a, d
}
func response(code int, data any, headers http.Header) *http.Response {
	b, _ := json.Marshal(data)
	if headers == nil {
		headers = http.Header{}
	}
	headers.Set("Content-Type", "application/json")
	return &http.Response{StatusCode: code, Header: headers, Body: io.NopCloser(strings.NewReader(string(b))), ContentLength: int64(len(b))}
}
func verifier(t *testing.T, h map[string]any, l []map[string]any, d map[string]any, modify func(int, *http.Response) *http.Response) (*Verifier, *int) {
	t.Helper()
	calls := 0
	v, e := New("owner", webhook, token, roundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Method != "GET" || r.Header.Get("Authorization") != "Bearer "+token {
			t.Fatal("wrong transport boundary")
		}
		var x *http.Response
		switch r.URL.RequestURI() {
		case "/repos/owner/repo/hooks/1234":
			x = response(200, h, nil)
		case "/repos/owner/repo/hooks/1234/deliveries?per_page=100":
			x = response(200, l, nil)
		case "/repos/owner/repo/hooks/1234/deliveries/999":
			x = response(200, d, nil)
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		if modify != nil {
			x = modify(calls, x)
		}
		return x, nil
	}), time.Now)
	if e != nil {
		t.Fatal(e)
	}
	return v, &calls
}
func check(t *testing.T, v *Verifier, o Origin, want bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if actual := v.Verify(ctx, o); actual != want {
		t.Fatalf("wanted %v, got %v", want, actual)
	}
}
func TestExactOriginalRecordedNonce(t *testing.T) {
	o, h, a, d := fixture()
	v, c := verifier(t, h, []map[string]any{a}, d, nil)
	check(t, v, o, true)
	if *c != 3 {
		t.Fatal(*c)
	}
}
func TestRecentSameGUIDManualRedeliveryCannotMatchOriginalNonce(t *testing.T) {
	o, h, a, d := fixture()
	red := map[string]any{}
	for k, v := range a {
		red[k] = v
	}
	red["id"] = 1000
	red["redelivery"] = true
	d["response"] = map[string]any{"headers": map[string]string{CorrelationHeader: nonce('x')}}
	v, c := verifier(t, h, []map[string]any{red, a}, d, nil)
	check(t, v, o, false)
	if *c != 3 {
		t.Fatal(*c)
	}
}
func TestOriginalStillValidWhenSeparateRetryExists(t *testing.T) {
	o, h, a, d := fixture()
	red := map[string]any{}
	for k, v := range a {
		red[k] = v
	}
	red["id"] = 1000
	red["redelivery"] = true
	v, _ := verifier(t, h, []map[string]any{red, a}, d, nil)
	check(t, v, o, true)
}
func TestMissingOrAmbiguousProviderObservation(t *testing.T) {
	for _, c := range []string{"missing", "redeliveryOnly", "duplicateOriginal", "unknownRedelivery", "wrongRepository", "wrongAction", "wrongStatus", "staleTime"} {
		t.Run(c, func(t *testing.T) {
			o, h, a, d := fixture()
			list := []map[string]any{a}
			switch c {
			case "missing":
				list = nil
			case "redeliveryOnly":
				a["redelivery"] = true
			case "duplicateOriginal":
				list = append(list, a)
			case "unknownRedelivery":
				delete(a, "redelivery")
			case "wrongRepository":
				a["repository_id"] = int64(17)
			case "wrongAction":
				a["action"] = "requested"
			case "wrongStatus":
				a["status_code"] = 502
			case "staleTime":
				a["delivered_at"] = o.ReceivedAt.Add(-2 * time.Minute)
			}
			v, calls := verifier(t, h, list, d, nil)
			check(t, v, o, false)
			if *calls > 2 {
				t.Fatal("detail not justified")
			}
		})
	}
}
func TestDetailNeedsExactOriginalRecordAndUniqueHeader(t *testing.T) {
	for _, c := range []string{"differentId", "redelivery", "differentURL", "wrongStatus", "missingHeader", "duplicateCase", "malformedNonce", "changedTime"} {
		t.Run(c, func(t *testing.T) {
			o, h, a, d := fixture()
			heads := map[string]string{CorrelationHeader: o.Nonce}
			switch c {
			case "differentId":
				d["id"] = 1000
			case "redelivery":
				d["redelivery"] = true
			case "differentURL":
				d["url"] = "https://other.invalid/webhook"
			case "wrongStatus":
				d["status_code"] = 200
			case "missingHeader":
				delete(heads, CorrelationHeader)
			case "duplicateCase":
				heads[strings.ToLower(CorrelationHeader)] = o.Nonce
			case "malformedNonce":
				heads[CorrelationHeader] = strings.Repeat("z", 43)
			case "changedTime":
				d["delivered_at"] = o.ReceivedAt
			}
			d["response"] = map[string]any{"headers": heads}
			v, _ := verifier(t, h, []map[string]any{a}, d, nil)
			check(t, v, o, false)
		})
	}
}
func TestWrongHookStopsBeforeDeliveryRead(t *testing.T) {
	for _, c := range []string{"id", "inactive", "events", "url", "form", "tls"} {
		t.Run(c, func(t *testing.T) {
			o, h, a, d := fixture()
			cfg := h["config"].(map[string]any)
			switch c {
			case "id":
				h["id"] = 15
			case "inactive":
				h["active"] = false
			case "events":
				h["events"] = []string{"issues"}
			case "url":
				cfg["url"] = "https://wrong.invalid/webhook"
			case "form":
				cfg["content_type"] = "form"
			case "tls":
				cfg["insecure_ssl"] = "1"
			}
			v, n := verifier(t, h, []map[string]any{a}, d, nil)
			check(t, v, o, false)
			if *n != 1 {
				t.Fatal(*n)
			}
		})
	}
}
func TestRateLimitRedirectMalformedBoundedAndCancel(t *testing.T) {
	for _, c := range []string{"rate", "403", "429", "redirect", "invalidJSON", "oversize", "type"} {
		t.Run(c, func(t *testing.T) {
			o, h, a, d := fixture()
			v, n := verifier(t, h, []map[string]any{a}, d, func(call int, r *http.Response) *http.Response {
				if call != 1 {
					return r
				}
				switch c {
				case "rate":
					r.Header.Set("X-RateLimit-Remaining", "0")
				case "403":
					r.StatusCode = 403
				case "429":
					r.StatusCode = 429
				case "redirect":
					r.StatusCode = 302
					r.Header.Set("Location", "https://other.invalid/")
				case "invalidJSON":
					r.Body = io.NopCloser(strings.NewReader("{bad"))
				case "oversize":
					r.ContentLength = 1 << 30
				case "type":
					r.Header.Set("Content-Type", "application/jsonp")
				}
				return r
			})
			check(t, v, o, false)
			if *n != 1 {
				t.Fatal(*n)
			}
		})
	}
	o, h, a, d := fixture()
	v, n := verifier(t, h, []map[string]any{a}, d, nil)
	if v.Verify(context.Background(), o) {
		t.Fatal("unbounded proof")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if v.Verify(ctx, o) || *n != 0 {
		t.Fatal("canceled made network call")
	}
}
func TestInputScopeAndFreshness(t *testing.T) {
	for _, c := range []string{"owner", "repo", "id", "hook", "guid", "nonce", "expired", "future", "longExpiry", "untrustedURL"} {
		t.Run(c, func(t *testing.T) {
			o, h, a, d := fixture()
			v, n := verifier(t, h, []map[string]any{a}, d, nil)
			switch c {
			case "owner":
				o.Owner = "other"
			case "repo":
				o.Repository = "owner/.."
			case "id":
				o.RepositoryID = "09007199254740993"
			case "hook":
				o.HookID = "1/other"
			case "guid":
				o.GUID = "not-guid"
			case "nonce":
				o.Nonce = "not-random"
			case "expired":
				o.ExpiresAt = time.Now().Add(-time.Second)
			case "future":
				o.ReceivedAt = time.Now().Add(time.Second)
			case "longExpiry":
				o.ExpiresAt = o.ReceivedAt.Add(time.Hour)
			case "untrustedURL":
				if _, e := New("owner", "http://ci.example.invalid/webhook", token, nil, time.Now); e == nil {
					t.Fatal("allowed http")
				}
				o.Owner = "other"
			}
			check(t, v, o, false)
			if *n != 0 {
				t.Fatal(fmt.Sprint(*n))
			}
		})
	}
}

func TestRateLimitCooldownNoReadBeforeProviderReset(t *testing.T) {
	o, h, a, d := fixture()
	clock := time.Now()
	v, n := verifier(t, h, []map[string]any{a}, d, func(call int, r *http.Response) *http.Response {
		if call == 1 {
			r.StatusCode = 429
			r.Header.Set("Retry-After", "90")
		}
		return r
	})
	v.now = func() time.Time { return clock }
	check(t, v, o, false)
	check(t, v, o, false)
	if *n != 1 {
		t.Fatal("repeated provider read during cooldown")
	}
	clock = clock.Add(89 * time.Second)
	check(t, v, o, false)
	if *n != 1 {
		t.Fatal("early provider retry")
	}
	clock = clock.Add(2 * time.Second)
	check(t, v, o, true)
	if *n != 4 {
		t.Fatal(*n)
	}
}
func TestPrimaryExhaustionRespectsProviderReset(t *testing.T) {
	o, h, a, d := fixture()
	clock := time.Now()
	reset := clock.Add(100 * time.Second)
	v, n := verifier(t, h, []map[string]any{a}, d, func(call int, r *http.Response) *http.Response {
		if call == 1 {
			r.Header.Set("X-RateLimit-Remaining", "0")
			r.Header.Set("X-RateLimit-Reset", fmt.Sprint(reset.Unix()))
		}
		return r
	})
	v.now = func() time.Time { return clock }
	check(t, v, o, false)
	clock = clock.Add(95 * time.Second)
	check(t, v, o, false)
	if *n != 1 {
		t.Fatal("primary cooldown violated")
	}
	clock = clock.Add(7 * time.Second)
	check(t, v, o, true)
	if *n != 4 {
		t.Fatal(*n)
	}
}

func TestRepositoryHookUnavailableDoesNotFallbackToOrganization(t *testing.T) {
	o, h, a, d := fixture()
	v, n := verifier(t, h, []map[string]any{a}, d, func(call int, r *http.Response) *http.Response {
		// A hook belonging to any other scope cannot be proven by the narrow
		// repository credential. No attempt to discover or read org hooks.
		if call == 1 {
			r.StatusCode = http.StatusNotFound
		}
		return r
	})
	check(t, v, o, false)
	if *n != 1 {
		t.Fatalf("unavailable repository hook performed additional reads: %d", *n)
	}
}
