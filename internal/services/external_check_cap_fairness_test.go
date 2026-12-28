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

// The real scheduler encounters the tightened wire cap only after five
// complete synthetic identities. An untouched sixth revision must not
// reserve a full-width turn or move the frozen historical cursor past it.
func TestExternalEffectiveCapLeavesUntouchedCandidateOrdinary(t *testing.T) {
	logger.InitLogger("error")
	store := &externalCheckTestStore{candidates: externalCheckCandidateFixtures(8)}
	for i := range store.candidates {
		event := &store.candidates[i].State.Observation.Event
		event.Repository.ID = int64(i + 1)
		event.Repository.FullName = fmt.Sprintf("owner/repo%d", i+1)
		event.CheckRun.HeadSHA = fmt.Sprintf("%040x", i+1)
	}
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
	calls := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		header := coreHeaders(5000, 4500-int64(calls), reset)
		if calls == 1 {
			header = make(http.Header)
		}
		return externalUntouchedCapResponse(t, req, header, now)
	})
	r.sweepExternalChecks(context.Background())
	require.Equal(t, 10, calls)
	require.Len(t, store.verified, 5)
	require.Nil(t, r.external.historyDeferred, "unattempted work does not receive a wide slot")
	require.Equal(t, store.candidates[4].State.FirstObservationID, r.external.cursor)
	require.NotContains(t, r.external.failedUntil, store.candidates[5].Revision)

	logical = now.Add(r.interval)
	r.sweepExternalChecks(context.Background())
	require.Equal(t, 16, calls, "all remaining cold terminal identities fit the next ordinary sweep")
	require.Len(t, store.verified, len(store.candidates))
	for i, evidence := range store.verified {
		require.Equal(t, store.candidates[i].State.Observation.Event.CheckRun.ID, evidence.CheckRunID)
		require.Equal(t, "completed", evidence.Status)
	}
}

func externalUntouchedCapResponse(t *testing.T, req *http.Request, header http.Header, now time.Time) (*http.Response, error) {
	t.Helper()
	parts := strings.Split(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo"), "/")
	repo, err := strconv.ParseInt(parts[0], 10, 64)
	require.NoError(t, err)
	var body string
	switch len(parts) {
	case 1:
		body = fmt.Sprintf(`{"id":%d,"full_name":"owner/repo%d"}`, repo, repo)
	case 3:
		require.Equal(t, "check-runs", parts[1])
		check, err := strconv.ParseInt(parts[2], 10, 64)
		require.NoError(t, err)
		require.Equal(t, repo+40, check)
		body = fmt.Sprintf(`{"url":%q,"id":%d,"app":{"id":12},"head_sha":"%040x","status":"completed","conclusion":"success","completed_at":%q}`, req.URL.String(), check, repo, now.Format(time.RFC3339))
	default:
		t.Fatalf("unexpected synthetic request path %s", req.URL.Path)
	}
	return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(strings.NewReader(body))}, nil
}

// An outer lane admission can be charged even though the exhausted shared
// wire never delegates the request. Both lanes must use the wire count.
func TestExternalEffectiveCapDoesNotDeferZeroDispatchLane(t *testing.T) {
	for _, priority := range []bool{true, false} {
		t.Run(fmt.Sprintf("priority=%t", priority), func(t *testing.T) {
			logger.InitLogger("error")
			candidates := externalCheckCandidateFixtures(1)
			store := &externalCheckTestStore{candidates: candidates}
			r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			require.NoError(t, r.EnableExternalCheckVerification(store))
			now := time.Now().UTC()
			r.externalClock = func() time.Time { return now }
			r.observeExternalCoreRate(coreHeaders(5000, 4500, now.Add(time.Hour)), now)
			wire := newExternalSweepTransport(r, externalCheckMockTransport(func(*http.Request) (*http.Response, error) {
				t.Fatal("exhausted wire must not delegate")
				return nil, nil
			}), 40)
			wire.dispatched, wire.effectiveLimit = 10, 10
			shared := &cappedExternalCheckTransport{next: wire, remaining: 30}
			lane := &cappedExternalCheckTransport{next: shared, remaining: 20}
			client := *r.client
			client.Transport = lane
			advance, stop := r.processExternalCheckCandidate(context.Background(), candidates[0], &client, 20, 40, priority, newExternalSweepCache())
			require.False(t, advance)
			require.True(t, stop)
			require.Equal(t, 10, wire.dispatched)
			require.Nil(t, r.external.priorityDeferred)
			require.Nil(t, r.external.historyDeferred)
			require.Empty(t, r.external.failedUntil)
			require.Empty(t, store.verified)
		})
	}
}
