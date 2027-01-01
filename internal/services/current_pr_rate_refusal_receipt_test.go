package services

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

// A typed global refusal stops this turn but an independently qualified
// low-water GraphQL header must also constrain subsequent turns after
// the temporary backoff ends. No provider request should be delegated
// while a known live primary reserve cannot fund even a cold alias.
func TestCurrentPRRefusalRetainsIndependentQuotaReceipt(t *testing.T) {
	for _, tc := range []struct {
		name, body, resource, remaining string
		status                          int
		retryAfter                      string
		wantNextCalls                   int
	}{
		{"typed rate limit with low header", `{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`, "graphql", "50", 200, "", 1},
		{"typed abuse with low header", `{"data":null,"errors":[{"type":"ABUSE_DETECTED"}]}`, "graphql", "50", 200, "", 1},
		{"explicit retry with low header", "{}", "graphql", "50", 200, "900", 1},
		{"http429 with low header", "{}", "graphql", "50", 429, "", 1},
		{"ordinary HTTP denial with low header", "{}", "graphql", "50", 403, "", 1},
		{"oversized HTTP200 with low header", strings.Repeat("x", maxReconciliationResponseBytes+1), "graphql", "50", 200, "", 1},
		{"typed rate error with wrong quota category", `{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`, "core", "50", 200, "", 2},
		{"typed rate error with missing remainder", `{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`, "graphql", "", 200, "", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := testProjectionDB(t)
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Second)
			logical := now
			e := models.CommitStatusEvent{ID: 1, Repository: models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}, SHA: fmt.Sprintf("%040x", 1), Context: "observed", State: "pending", CreatedAt: now}
			_, err := db.StoreCommitStatusObservation(ctx, e, "status", now)
			require.NoError(t, err)
			r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			r.externalClock = func() time.Time { return logical }
			r.externalDispatchWait = func(context.Context, time.Duration) error { return nil }
			require.NoError(t, r.EnableExternalCheckVerification(db))
			p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
			require.NoError(t, err)
			require.NoError(t, r.EnableCurrentPRProjection(p))
			r.observeExternalCoreRate(coreHeaders(5000, 4500, now.Add(time.Hour)), now)
			calls := 0
			r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				require.Equal(t, http.MethodPost, req.Method)
				calls++
				h := http.Header{}
				h.Set("X-RateLimit-Resource", tc.resource)
				h.Set("X-RateLimit-Limit", "5000")
				if tc.remaining != "" {
					h.Set("X-RateLimit-Remaining", tc.remaining)
				}
				h.Set("X-RateLimit-Reset", strconv.FormatInt(now.Add(time.Hour).Unix(), 10))
				if tc.retryAfter != "" {
					h.Set("Retry-After", tc.retryAfter)
				}
				return &http.Response{StatusCode: tc.status, Header: h, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})
			r.sweepExternalChecks(ctx)
			require.Equal(t, 1, calls)
			observed, err := p.Summary(ctx, 0, 0, true)
			require.NoError(t, err)
			require.False(t, observed.Checks.Complete)
			logical = now.Add(16 * time.Minute)
			r.sweepExternalChecks(ctx)
			t.Logf("delegated graph calls after retry/backoff=%d want=%d retryAt=%s", calls, tc.wantNextCalls, r.retryAt)
			require.Equal(t, tc.wantNextCalls, calls)
			require.Equal(t, int64(4500), r.externalCoreRate.remaining, "GraphQL must not debit core")
		})
	}
}

// Actual prior qualified window has later reset than a subsequently
// exhausted typed refusal. Its shorter global backoff cannot discard the
// independent zero balance or grant cold authority within the old window.
func TestCurrentPRExhaustedTypedRefusalPreservesPriorWindow(t *testing.T) {
	db, _ := testProjectionDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	logical := now
	e := models.CommitStatusEvent{ID: 1, Repository: models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}, SHA: fmt.Sprintf("%040x", 1), Context: "observed", State: "pending", CreatedAt: now}
	_, err := db.StoreCommitStatusObservation(ctx, e, "status", now)
	require.NoError(t, err)
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	r.externalClock = func() time.Time { return logical }
	r.externalDispatchWait = func(context.Context, time.Duration) error { return nil }
	require.NoError(t, r.EnableExternalCheckVerification(db))
	p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
	require.NoError(t, err)
	require.NoError(t, r.EnableCurrentPRProjection(p))
	r.observeExternalCoreRate(coreHeaders(5000, 4500, now.Add(time.Hour)), now)
	calls := 0
	shorterReset := now.Add(30 * time.Minute)
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, http.MethodPost, req.Method)
		calls++
		if calls == 1 {
			return matchingGraphQLReceipt(t, syntheticGraphQLResponse(t, req, map[int][]int{1: {10000}}, now, 4900)), nil
		}
		h := http.Header{}
		h.Set("X-RateLimit-Resource", "graphql")
		h.Set("X-RateLimit-Limit", "5000")
		h.Set("X-RateLimit-Remaining", "0")
		h.Set("X-RateLimit-Reset", strconv.FormatInt(shorterReset.Unix(), 10))
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(`{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`))}, nil
	})
	r.sweepExternalChecks(ctx)
	require.Equal(t, 2, calls)
	require.True(t, shorterReset.Equal(r.retryAt))
	logical = now.Add(31 * time.Minute)
	r.sweepExternalChecks(ctx)
	require.Equal(t, 2, calls, "expired shorter backoff cannot permit a cold request within prior low-water window")
	summary, err := p.Summary(ctx, 0, 0, true)
	require.NoError(t, err)
	require.False(t, summary.Checks.Complete)
}
