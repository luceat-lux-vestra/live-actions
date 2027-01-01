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

	"github.com/gateixeira/live-actions/internal/currentpr"
	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

// A successful HTTP response can finish a provider admission at exhaustion.
// Explicit contradictory same-response headers cannot grant more requests.
func TestCurrentPRHTTP200ContradictoryQuotaStopsExpansion(t *testing.T) {
	for _, tc := range []struct {
		name, remaining, headerLimit, variation string
		resetOffset                             time.Duration
		exhausted                               bool
		want                                    int
	}{
		{name: "explicit exhausted header despite high body", remaining: "0", headerLimit: "5000", resetOffset: time.Hour, exhausted: true, want: 1},
		{name: "header reset contradicts body", remaining: "4900", headerLimit: "5000", resetOffset: 40 * time.Minute, want: 1},
		{name: "non-exhausted header reserve breached despite high body", remaining: "50", headerLimit: "5000", resetOffset: time.Hour, want: 1},
		{name: "header limit contradicts body", remaining: "4900", headerLimit: "6000", resetOffset: time.Hour, want: 1},
		{name: "missing header receipt", remaining: "4900", headerLimit: "5000", resetOffset: time.Hour, variation: "missing", want: 1},
		{name: "ambiguous header receipt", remaining: "4900", headerLimit: "5000", resetOffset: time.Hour, variation: "duplicate", want: 1},
		{name: "wrong category", remaining: "4900", headerLimit: "5000", resetOffset: time.Hour, variation: "core", want: 1},
		{name: "implausible header reset", remaining: "4900", headerLimit: "5000", resetOffset: 3 * time.Hour, want: 1},
		{name: "matching receipts", remaining: "4900", headerLimit: "5000", resetOffset: time.Hour, want: 2},
		{name: "one-second reset skew and lower balance above reserve", remaining: "2500", headerLimit: "5000", resetOffset: time.Hour + time.Second, want: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := testProjectionDB(t)
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Second)
			e := models.CommitStatusEvent{ID: 1, Repository: models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}, SHA: fmt.Sprintf("%040x", 10000), Context: "admitted", State: "pending", CreatedAt: now}
			_, err := db.StoreCommitStatusObservation(ctx, e, "fixture", now)
			require.NoError(t, err)
			r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			r.externalClock = func() time.Time { return now }
			r.externalDispatchWait = func(context.Context, time.Duration) error { return nil }
			require.NoError(t, r.EnableExternalCheckVerification(db))
			p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
			require.NoError(t, err)
			require.NoError(t, r.EnableCurrentPRProjection(p))
			r.observeExternalCoreRate(coreHeaders(5000, 4500, now.Add(time.Hour)), now)
			graph := 0
			r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				require.Equal(t, http.MethodPost, req.Method)
				graph++
				h := http.Header{}
				h.Set("X-RateLimit-Resource", "graphql")
				h.Set("X-RateLimit-Limit", tc.headerLimit)
				h.Set("X-RateLimit-Remaining", tc.remaining)
				h.Set("X-RateLimit-Reset", strconv.FormatInt(now.Add(tc.resetOffset).Unix(), 10))
				switch tc.variation {
				case "missing":
					h.Del("X-RateLimit-Remaining")
				case "duplicate":
					h.Add("X-RateLimit-Remaining", "4900")
				case "core":
					h.Set("X-RateLimit-Resource", "core")
				}
				body := syntheticGraphQLResponse(t, req, map[int][]int{1: {10000}}, now, 4900)
				return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
			})
			r.sweepExternalChecks(ctx)
			t.Logf("graph_dispatches=%d retry_at=%s", graph, r.retryAt)
			require.Equal(t, tc.want, graph, "only qualified, sufficiently funded receipts may expand")
			require.Equal(t, int64(4500), r.externalCoreRate.remaining, "GraphQL may not debit unrelated core quota")
			if tc.want == 2 {
				summary, err := p.Summary(ctx, 0, 0, true)
				require.NoError(t, err)
				require.True(t, summary.Checks.Complete)
			}
			if tc.variation == "missing" || tc.variation == "duplicate" {
				// The first typed inventory response is not rewritten;
				// only expansion authority is withheld.
				require.True(t, r.retryAt.IsZero())
			}
			if tc.exhausted {
				require.True(t, now.Add(time.Hour).Equal(r.retryAt), "qualified exhausted header must retain a shared backoff window")
			}
		})
	}
}

// A bounded response body failure cannot hide the independent exhausted
// GraphQL header or allow retained REST work to resume in the same turn.
func TestCurrentPRHTTP200ExhaustedHeaderSurvivesOversizedBody(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	r := &RunReconciler{interval: 15 * time.Minute, externalClock: func() time.Time { return now }}
	h := http.Header{}
	h.Set("X-RateLimit-Resource", "graphql")
	h.Set("X-RateLimit-Limit", "5000")
	h.Set("X-RateLimit-Remaining", "0")
	h.Set("X-RateLimit-Reset", strconv.FormatInt(now.Add(time.Hour).Unix(), 10))
	page, err := r.readCurrentGraphQLResponse(&http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", maxReconciliationResponseBytes+1)))}, currentpr.BatchPage{ActualDispatches: 1})
	require.ErrorIs(t, err, currentpr.ErrSharedBackoff)
	require.True(t, now.Add(time.Hour).Equal(r.retryAt))
	require.Empty(t, page.Body)
	require.NotNil(t, page.RateHeader)
	require.Zero(t, page.RateHeader.Remaining)
}
