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

	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
)

// All requests are intercepted by an inert local RoundTripper. The fixture
// exercises only the actual scheduler's quota and queue-accounting contract.
func TestExternalWideEffectiveCapReleasesSlotAndPreservesReserve(t *testing.T) {
	for _, priority := range []bool{true, false} {
		for _, reserve := range []bool{false, true} {
			t.Run(fmt.Sprintf("priority=%t/reserve=%t", priority, reserve), func(t *testing.T) {
				testExternalWideCapDisposition(t, priority, reserve)
			})
		}
	}
}

func testExternalWideCapDisposition(t *testing.T, priority, reserve bool) {
	logger.InitLogger("error")
	store := &externalCheckTestStore{candidates: externalCheckCandidateFixtures(2)}
	c := store.candidates[0]
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	require.NoError(t, r.EnableExternalCheckVerification(store))
	now := time.Now().UTC().Truncate(time.Second)
	logical := now
	reset := now.Add(time.Hour)
	r.externalClock = func() time.Time { return logical }
	r.externalDispatchWait = func(ctx context.Context, wait time.Duration) error {
		logical = logical.Add(wait)
		return ctx.Err()
	}
	r.observeExternalCoreRate(coreHeaders(5000, 4500, reset), now)
	require.Equal(t, 40, r.externalDispatchAllowance(now))
	require.True(t, r.external.deferFullBudget(c, priority))
	calls := 0
	ordinary := false
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		if !ordinary {
			return externalWideCapFixtureResponse(t, req, reserve, calls, reset)
		}
		// The following ordinary turn should skip the cooled exact revision
		// and persist fresh evidence for the other identity.
		require.NotContains(t, req.URL.Path, "/check-runs/41")
		resp, err := externalCheckRedirectSweepResponse(t, req, false)
		resp.Header = coreHeaders(5000, 4500-int64(calls), reset)
		return resp, err
	})
	r.sweepExternalChecks(context.Background())
	require.Empty(t, store.verified)
	if reserve {
		require.Equal(t, 1, calls, "actual shared reserve forbids further dispatches")
		require.True(t, r.external.isDeferred(c.Revision))
		require.NotContains(t, r.external.failedUntil, c.Revision)
		r.sweepExternalChecks(context.Background())
		require.Equal(t, 1, calls, "reserve stop remains in force on the next turn")
		return
	}

	require.Equal(t, externalCheckRequestBudget, calls, "first missing header permanently tightens this sweep")
	require.False(t, r.external.isDeferred(c.Revision), "exhausted full-width attempt releases its slot")
	require.True(t, r.external.failedUntil[c.Revision].After(now.Add(r.interval)))
	ordinary = true
	logical = now.Add(r.interval)
	r.sweepExternalChecks(context.Background())
	require.Len(t, store.verified, 1)
	require.EqualValues(t, 42, store.verified[0].CheckRunID, "ordinary work progresses without partial evidence")
	require.LessOrEqual(t, calls-externalCheckRequestBudget, externalCheckMaxDispatch)
}

func externalWideCapFixtureResponse(t *testing.T, req *http.Request, reserve bool, calls int, reset time.Time) (*http.Response, error) {
	t.Helper()
	if reserve {
		require.Equal(t, "/repos/owner/repo", req.URL.Path)
		return &http.Response{StatusCode: http.StatusOK, Header: coreHeaders(5000, 1000, reset), Body: io.NopCloser(strings.NewReader(`{"id":9,"full_name":"owner/repo"}`))}, nil
	}
	header := coreHeaders(5000, 4500-int64(calls), reset)
	if calls == 1 {
		header = make(http.Header) // genuine missing quota evidence in the mock
	}
	step, err := strconv.Atoi(req.URL.Query().Get("test_step"))
	if req.URL.Query().Has("test_step") {
		require.NoError(t, err)
	}
	if step < 3 {
		target := *req.URL
		query := target.Query()
		query.Set("test_step", strconv.Itoa(step+1))
		target.RawQuery = query.Encode()
		header.Set("Location", target.String())
		return &http.Response{StatusCode: http.StatusFound, Header: header, Body: io.NopCloser(strings.NewReader(""))}, nil
	}
	resp, err := externalCheckRedirectSweepResponse(t, req, false)
	resp.Header = header
	return resp, err
}

func TestExternalEffectiveCapRetainsPartialDeferral(t *testing.T) {
	for _, priority := range []bool{true, false} {
		t.Run(fmt.Sprintf("priority=%t", priority), func(t *testing.T) {
			logger.InitLogger("error")
			store := &externalCheckTestStore{candidates: externalCheckCandidateFixtures(1)}
			c := store.candidates[0]
			r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			require.NoError(t, r.EnableExternalCheckVerification(store))
			now := time.Now().UTC().Truncate(time.Second)
			reset := now.Add(time.Hour)
			r.externalClock = func() time.Time { return now }
			r.observeExternalCoreRate(coreHeaders(5000, 4500, reset), now)
			calls := 0
			// Tightened quota share reaches its effective cap but not the
			// reserved core quota floor. No request is sent after that cap.
			wire := newExternalSweepTransport(r, externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, "/repos/owner/repo", req.URL.Path)
				return &http.Response{StatusCode: http.StatusOK, Header: coreHeaders(5000, 1003, reset), Body: io.NopCloser(strings.NewReader(`{"id":9,"full_name":"owner/repo"}`))}, nil
			}), 40)
			client := *r.client
			client.Transport = &cappedExternalCheckTransport{next: wire, remaining: 20}
			advance, stop := r.processExternalCheckCandidate(context.Background(), c, &client, 20, 40, priority, newExternalSweepCache())
			require.True(t, advance)
			require.True(t, stop)
			require.Equal(t, 1, calls)
			require.True(t, r.external.isDeferred(c.Revision))
			require.NotContains(t, r.external.failedUntil, c.Revision)
			require.Empty(t, store.verified)
		})
	}
}
