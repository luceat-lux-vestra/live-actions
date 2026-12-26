// Local-only proof adapter candidate. No listener, production config, signing
// key, notification transport, network calls on import or periodic work.
package ciattest

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Origin correlation is generated locally for the exact fresh durable-admission
// response, never supplied by a browser or read from the webhook JSON. The source
// will bind it to a 202 response only and retain it until native committed/receipt
// evidence is ready. No proof if provider cannot record/return the exact nonce.
type Origin struct {
	Owner, Repository, RepositoryID, HookID, GUID, Nonce string
	ReceivedAt, ExpiresAt                                time.Time
}

const CorrelationHeader = "X-Live-Actions-CI-Receipt"

var (
	repoRE  = regexp.MustCompile(`^[A-Za-z0-9-]+/[A-Za-z0-9_.-]+$`)
	ownerRE = regexp.MustCompile(`^[A-Za-z0-9-]{1,39}$`)
	guidRE  = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	nonceRE = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)
	tokRE   = regexp.MustCompile(`^[A-Za-z0-9_-]{16,512}$`)
	denied  = errors.New("GitHub delivery provenance unavailable")
)

func numeric(s string) (int64, bool) {
	n, e := strconv.ParseInt(s, 10, 64)
	return n, e == nil && n > 0 && strconv.FormatInt(n, 10) == s
}
func validNonce(s string) bool {
	if !nonceRE.MatchString(s) {
		return false
	}
	b, e := base64.RawURLEncoding.DecodeString(s)
	return e == nil && len(b) == 32 && base64.RawURLEncoding.EncodeToString(b) == s
}
func valid(o Origin, now time.Time) bool {
	_, r := numeric(o.RepositoryID)
	_, h := numeric(o.HookID)
	return ownerRE.MatchString(o.Owner) && repoRE.MatchString(o.Repository) && strings.HasPrefix(o.Repository, o.Owner+"/") && len(o.Repository) <= 200 && !strings.HasSuffix(o.Repository, "/.") && !strings.HasSuffix(o.Repository, "/..") && r && h && guidRE.MatchString(o.GUID) && validNonce(o.Nonce) && !o.ReceivedAt.IsZero() && !o.ExpiresAt.IsZero() && !now.Before(o.ReceivedAt) && now.Before(o.ExpiresAt) && o.ExpiresAt.Sub(o.ReceivedAt) > 0 && o.ExpiresAt.Sub(o.ReceivedAt) <= 5*time.Minute
}

// Exact deployment origin, independent narrow Webhooks read credential, and
// HTTPS-bound transport. This function is injectable for offline fixture tests.
type Verifier struct {
	owner, webhookURL, token string
	client                   *http.Client
	now                      func() time.Time
	rateMu                   sync.Mutex
	blockedUntil             time.Time
}

func New(owner, webhookURL, token string, transport http.RoundTripper, clock func() time.Time) (*Verifier, error) {
	u, e := url.Parse(webhookURL)
	if e != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "/webhook" || u.RawPath != "" || !ownerRE.MatchString(owner) || !tokRE.MatchString(token) || clock == nil {
		return nil, denied
	}
	if transport == nil {
		transport = http.DefaultTransport
	}
	return &Verifier{owner: owner, webhookURL: webhookURL, token: token, client: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, now: clock}, nil
}

// Passive shared-provider cooldown: the next genuine event after the indicated
// time may attempt a read; no scheduled check, retry loop or synthetic event.
func (v *Verifier) mayRead() bool {
	v.rateMu.Lock()
	defer v.rateMu.Unlock()
	return !v.now().Before(v.blockedUntil)
}
func (v *Verifier) observeRate(h http.Header, status int) bool {
	if status != http.StatusForbidden && status != http.StatusTooManyRequests && h.Get("X-RateLimit-Remaining") != "0" {
		return true
	}
	now := v.now()
	until := now.Add(time.Minute)
	if raw := h.Get("Retry-After"); raw != "" {
		if seconds, e := strconv.ParseInt(raw, 10, 64); e == nil && seconds > 0 {
			if seconds > 86400*30 {
				seconds = 86400 * 30
			}
			candidate := now.Add(time.Duration(seconds) * time.Second)
			if candidate.After(until) {
				until = candidate
			}
		} else if when, e := http.ParseTime(raw); e == nil && when.After(until) {
			until = when
		}
	}
	if h.Get("X-RateLimit-Remaining") == "0" {
		if seconds, e := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64); e == nil && seconds > 0 {
			when := time.Unix(seconds, 0)
			if when.After(until) {
				until = when
			}
		}
	}
	v.rateMu.Lock()
	if until.After(v.blockedUntil) {
		v.blockedUntil = until
	}
	v.rateMu.Unlock()
	return false
}
func (v *Verifier) get(ctx context.Context, path string, out any, max int64) error {
	if ctx.Err() != nil || !v.mayRead() {
		return denied
	}
	req, e := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.github.com"+path, nil)
	if e != nil {
		return denied
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("Authorization", "Bearer "+v.token)
	req.Header.Set("X-GitHub-Api-Version", "2026-03-10")
	res, e := v.client.Do(req)
	if e != nil {
		return denied
	}
	defer res.Body.Close()
	if !v.observeRate(res.Header, res.StatusCode) || res.StatusCode != http.StatusOK || res.ContentLength > max || ctx.Err() != nil {
		return denied
	}
	if typ, _, err := mime.ParseMediaType(res.Header.Get("Content-Type")); err != nil || typ != "application/json" {
		return denied
	}
	// Decode narrow selected metadata only. The detail endpoint includes the
	// original request payload, which is intentionally neither captured as RawMessage
	// nor logged, stored or returned. Oversized/partial bodies fail closed.
	lr := &io.LimitedReader{R: res.Body, N: max + 1}
	d := json.NewDecoder(lr)
	if e := d.Decode(out); e != nil {
		return denied
	}
	var extra any
	if e := d.Decode(&extra); e != io.EOF || lr.N <= 0 || ctx.Err() != nil {
		return denied
	}
	return nil
}

type hook struct {
	ID     int64    `json:"id"`
	Active bool     `json:"active"`
	Events []string `json:"events"`
	Config struct {
		URL         string `json:"url"`
		ContentType string `json:"content_type"`
		InsecureSSL string `json:"insecure_ssl"`
	} `json:"config"`
}
type attempt struct {
	ID           int64     `json:"id"`
	GUID         string    `json:"guid"`
	DeliveredAt  time.Time `json:"delivered_at"`
	Redelivery   *bool     `json:"redelivery"`
	StatusCode   int       `json:"status_code"`
	Event        string    `json:"event"`
	Action       string    `json:"action"`
	RepositoryID int64     `json:"repository_id"`
}
type detail struct {
	attempt
	URL      string `json:"url"`
	Response struct {
		Headers map[string]string `json:"headers"`
	} `json:"response"`
}

func enabled(h hook) bool {
	for _, x := range h.Events {
		if x == "workflow_run" || x == "*" {
			return true
		}
	}
	return false
}
func window(a attempt, o Origin) bool {
	delta := a.DeliveredAt.Sub(o.ReceivedAt)
	return !a.DeliveredAt.IsZero() && delta >= -time.Minute && delta <= time.Minute
}
func same(a, b attempt) bool {
	return a.ID == b.ID && a.GUID == b.GUID && a.DeliveredAt.Equal(b.DeliveredAt) && a.Redelivery != nil && b.Redelivery != nil && *a.Redelivery == *b.Redelivery && a.StatusCode == b.StatusCode && a.Event == b.Event && a.Action == b.Action && a.RepositoryID == b.RepositoryID
}
func header(h map[string]string, name string) (string, bool) {
	var found string
	var n int
	for k, v := range h {
		if strings.EqualFold(k, name) {
			found = v
			n++
		}
	}
	return found, n == 1
}

// Verify is one bounded event-driven read. Caller owns short, finite context
// and source-level queue/admission. No re-delivery, polling, retry, DB changes,
// or push is performed here. An optional single delayed observation may be
// separately scheduled by the existing per-event worker only if still fresh.
func (v *Verifier) Verify(ctx context.Context, o Origin) bool {
	if ctx.Err() != nil || o.Owner != v.owner || !valid(o, v.now()) {
		return false
	}
	// Require an explicit deadline within the event's freshness horizon. Lack
	// of a bounded context is unsafe to inject into the source worker.
	d, ok := ctx.Deadline()
	if !ok || d.After(o.ExpiresAt) {
		return false
	}
	rID, _ := numeric(o.RepositoryID)
	hID, _ := numeric(o.HookID)
	p := "/repos/" + o.Repository + "/hooks/" + o.HookID
	var h hook
	if v.get(ctx, p, &h, 256<<10) != nil || h.ID != hID || !h.Active || !enabled(h) || h.Config.URL != v.webhookURL || h.Config.ContentType != "json" || h.Config.InsecureSSL != "0" {
		return false
	}
	var list []attempt
	if v.get(ctx, p+"/deliveries?per_page=100", &list, 2<<20) != nil || len(list) > 100 {
		return false
	}
	var original *attempt
	for i := range list {
		a := &list[i]
		if a.GUID != o.GUID {
			continue
		}
		if a.Redelivery == nil || a.ID <= 0 || a.RepositoryID != rID || a.Event != "workflow_run" || a.Action != "completed" {
			return false
		}
		if *a.Redelivery {
			continue
		}
		if original != nil || a.StatusCode != 202 || !window(*a, o) {
			return false
		}
		original = a
	}
	if original == nil {
		return false
	}
	var recorded detail
	if v.get(ctx, p+"/deliveries/"+strconv.FormatInt(original.ID, 10), &recorded, 8<<20) != nil || !same(recorded.attempt, *original) || recorded.URL != v.webhookURL {
		return false
	}
	nonce, ok := header(recorded.Response.Headers, CorrelationHeader)
	return ok && validNonce(nonce) && subtle.ConstantTimeCompare([]byte(nonce), []byte(o.Nonce)) == 1 && ctx.Err() == nil && valid(o, v.now())
}
