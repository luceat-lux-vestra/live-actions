package services

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/currentpr"
	"github.com/stretchr/testify/require"
)

func backoffFixtureBody(t *testing.T, limit int, reset time.Time, typedRefusal bool) string {
	t.Helper()
	body := map[string]any{"data": map[string]any{"rateLimit": map[string]any{"cost": 1, "limit": limit, "remaining": 2, "resetAt": reset}}}
	if typedRefusal {
		body["errors"] = []map[string]string{{"type": "RATE_LIMITED"}}
	}
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	return string(raw)
}

// The same typed evidence that constrains/qualifies dispatch must also
// qualify a primary reset extension. A contradictory body can never enlarge
// the shared REST/GraphQL stop, but an explicit refusal still stops the turn.
func TestCurrentGraphQLBackoffOnlyExtendsQualifiedReceipt(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	reset := now.Add(45 * time.Minute)
	for _, tc := range []struct {
		name, body, retry string
		limit             []string
		status            int
		want              time.Duration
	}{
		{name: "missing limit cannot extend", body: "{}", status: 200, want: 15 * time.Minute},
		{name: "invalid limit cannot extend", body: "{}", limit: []string{"0"}, status: 200, want: 15 * time.Minute},
		{name: "duplicate limit cannot extend", body: "{}", limit: []string{"5000", "5000"}, status: 200, want: 15 * time.Minute},
		{name: "contradictory reset cannot extend", body: backoffFixtureBody(t, 5000, reset.Add(-10*time.Minute), false), limit: []string{"5000"}, status: 200, want: 15 * time.Minute},
		{name: "contradictory limit cannot extend", body: backoffFixtureBody(t, 6000, reset, false), limit: []string{"5000"}, status: 200, want: 15 * time.Minute},
		{name: "typed refusal contradictory reset", body: backoffFixtureBody(t, 5000, reset.Add(time.Minute), true), limit: []string{"5000"}, status: 200, want: 15 * time.Minute},
		{name: "retry remains independently valid", body: backoffFixtureBody(t, 5000, reset.Add(time.Minute), false), limit: []string{"5000"}, status: 503, retry: "1200", want: 20 * time.Minute},
		{name: "429 contradictory reset", body: backoffFixtureBody(t, 5000, reset.Add(time.Minute), true), limit: []string{"5000"}, status: 429, want: 15 * time.Minute},
		{name: "header only remains valid", body: `{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`, limit: []string{"5000"}, status: 200, want: 45 * time.Minute},
		{name: "nearby typed reset may extend", body: backoffFixtureBody(t, 5000, reset.Add(-time.Second), false), limit: []string{"5000"}, status: 200, want: 45 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &RunReconciler{interval: 15 * time.Minute, externalClock: func() time.Time { return now }}
			h := http.Header{}
			h.Set("X-RateLimit-Resource", "graphql")
			h.Set("X-RateLimit-Remaining", "0")
			h.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
			for _, lim := range tc.limit {
				h.Add("X-RateLimit-Limit", lim)
			}
			if tc.retry != "" {
				h.Set("Retry-After", tc.retry)
			}
			_, err := r.readCurrentGraphQLResponse(&http.Response{StatusCode: tc.status, Header: h, Body: io.NopCloser(strings.NewReader(tc.body))}, currentpr.BatchPage{ActualDispatches: 1})
			if tc.status == 200 && currentpr.BodyHasSharedBackoff([]byte(tc.body)) {
				require.NoError(t, err, "typed refusal passes through for worker classification")
			} else {
				require.ErrorIs(t, err, currentpr.ErrSharedBackoff)
			}
			require.Equal(t, tc.want, r.retryAt.Sub(now))
		})
	}
}

// A transport can return complete JSON bytes alongside an error. The
// body is unavailable for publication, but an independently parseable
// bounded 403 refusal must still stop both lanes.
type partialGraphQLBody struct{ data string }

func (r *partialGraphQLBody) Read(dst []byte) (int, error) {
	n := copy(dst, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, io.ErrUnexpectedEOF
	}
	return n, nil
}

func TestCurrentGraphQLPartialHTTP403RefusalStopsSharedTurn(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, body string
		stop       bool
	}{
		{"complete rate-limit message with read error", `{"message":"You have exceeded a secondary rate limit"}`, true},
		{"incomplete rate-like message", `{"message":"secondary rate limit`, false},
		{"complete prefix followed by malformed JSON", `{"message":"secondary rate limit"}x`, false},
		{"complete ordinary denial", `{"message":"Resource not accessible"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &RunReconciler{interval: 15 * time.Minute, externalClock: func() time.Time { return now }}
			page, err := r.readCurrentGraphQLResponse(&http.Response{StatusCode: 403, Body: io.NopCloser(&partialGraphQLBody{data: tc.body})}, currentpr.BatchPage{ActualDispatches: 1})
			require.Empty(t, page.Body, "read-error body cannot be published as qualified alias data")
			if tc.stop {
				require.ErrorIs(t, err, currentpr.ErrSharedBackoff)
				require.Equal(t, now.Add(15*time.Minute), r.retryAt)
				return
			}
			require.Error(t, err)
			require.NotErrorIs(t, err, currentpr.ErrSharedBackoff)
			require.True(t, r.retryAt.IsZero())
		})
	}
}

func TestCurrentGraphQLPartialBodyContradictionCannotExtendStop(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	reset := now.Add(45 * time.Minute)
	for _, status := range []int{http.StatusOK, http.StatusForbidden} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			r := &RunReconciler{interval: 15 * time.Minute, externalClock: func() time.Time { return now }}
			h := http.Header{}
			h.Set("X-RateLimit-Resource", "graphql")
			h.Set("X-RateLimit-Limit", "5000")
			h.Set("X-RateLimit-Remaining", "0")
			h.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
			body := backoffFixtureBody(t, 5000, reset.Add(time.Minute), false)
			// Complete valid quota JSON plus a rate-limit message, followed by a
			// transport error. No alias data can be published from this response.
			body = strings.TrimSuffix(body, "}") + `,"message":"secondary rate limit"}`
			page, err := r.readCurrentGraphQLResponse(&http.Response{StatusCode: status, Header: h, Body: io.NopCloser(&partialGraphQLBody{data: body})}, currentpr.BatchPage{ActualDispatches: 1})
			require.ErrorIs(t, err, currentpr.ErrSharedBackoff)
			require.Empty(t, page.Body)
			require.NotNil(t, page.RateHeader)
			require.Equal(t, now.Add(15*time.Minute), r.retryAt)
		})
	}
}

func TestCurrentGraphQLPartialHTTP200TypedRefusalStopsSharedTurn(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, body string
		stop       bool
	}{
		{"complete rate-limit", `{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`, true},
		{"complete abuse", `{"data":null,"errors":[{"type":"ABUSE_DETECTED"}]}`, true},
		{"incomplete typed refusal", `{"errors":[{"type":"RATE_LIMITED"}`, false},
		{"malformed trailing text", `{"data":null,"errors":[{"type":"RATE_LIMITED"}]}x`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &RunReconciler{interval: 15 * time.Minute, externalClock: func() time.Time { return now }}
			page, err := r.readCurrentGraphQLResponse(&http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(&partialGraphQLBody{data: tc.body})}, currentpr.BatchPage{ActualDispatches: 1})
			require.Empty(t, page.Body)
			if tc.stop {
				require.ErrorIs(t, err, currentpr.ErrSharedBackoff)
				require.Equal(t, now.Add(15*time.Minute), r.retryAt)
				return
			}
			require.Error(t, err)
			require.NotErrorIs(t, err, currentpr.ErrSharedBackoff)
			require.True(t, r.retryAt.IsZero())
		})
	}
}
