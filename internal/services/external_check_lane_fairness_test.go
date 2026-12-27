package services

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
)

// Actual SQLite and bounded mock HTTP, reproducing the independent B3
// counterexample: old current identity cost9, continuous new cost3.
func TestExternalHistoricalPartialGetsFullBudgetUnderContinuousArrivals(t *testing.T) {
	logger.InitLogger("error")
	w, rd, err := database.InitDB(filepath.Join(t.TempDir(), "history-wide.db"))
	require.NoError(t, err)
	db := database.NewDBWrapper(w, rd)
	t.Cleanup(func() { db.StopExternalQueries(); _ = rd.Close(); _ = w.Close() })
	ctx := context.Background()
	seed := func(id int64, at time.Time) {
		ev := externalCheckStateFixture().Observation.Event
		ev.CheckRun.ID = id
		ev.CheckRun.Name = "review"
		ev.CheckRun.HeadSHA = fmt.Sprintf("%040x", id)
		ev.CheckRun.StartedAt = &at
		inserted, err := db.StoreCheckRunObservation(ctx, ev, fmt.Sprintf("seed-%d", id), at)
		require.NoError(t, err)
		require.True(t, inserted)
	}
	seed(1, time.Now().UTC().Add(-3*time.Hour))
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	cs, err := db.ListExternalCheckVerificationCandidates(ctx, time.Now(), time.Now(), 0, upper, 10, true)
	require.NoError(t, err)
	require.Len(t, cs, 1)
	old := cs[0]
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	require.NoError(t, r.EnableExternalCheckVerification(db))
	calls := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		h := make(http.Header)
		body := ""
		step, _ := strconv.Atoi(req.URL.Query().Get("mock_step"))
		redirect := func() (*http.Response, error) {
			u := *req.URL
			q := u.Query()
			q.Set("mock_step", strconv.Itoa(step+1))
			u.RawQuery = q.Encode()
			h.Set("Location", u.String())
			return &http.Response{StatusCode: 302, Header: h, Body: io.NopCloser(strings.NewReader(""))}, nil
		}
		switch {
		case req.URL.Path == "/repos/owner/repo":
			body = `{"id":9,"full_name":"owner/repo"}`
		case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"):
			id, err := strconv.ParseInt(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"), 10, 64)
			require.NoError(t, err)
			if id == 1 && step < 3 {
				return redirect()
			}
			body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":12},"head_sha":"%040x","status":"in_progress"}`, id, id, id)
		case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/commits/"):
			sha := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/commits/"), "/pulls")
			if sha == fmt.Sprintf("%040x", 1) && step < 3 {
				return redirect()
			}
			body = fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":9}},"head":{"sha":%q}}]`, sha)
		case req.URL.Path == "/repos/owner/repo/pulls":
			body = "[]"
		default:
			t.Fatalf("unexpected mock path %s", req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	for id := int64(2); id <= 7; id++ {
		seed(id, time.Now().UTC().Add(-time.Second))
		before := calls
		r.sweepExternalChecks(ctx)
		require.LessOrEqual(t, calls-before, externalCheckRequestBudget)
		switch id {
		case 2:
			require.Equal(t, 10, calls-before)
			_, err := db.GetExternalCheckVerification(ctx, 9, 2)
			require.NoError(t, err)
			require.NotNil(t, r.external.historyDeferred)
			require.Equal(t, old.Revision, r.external.historyDeferred.revision)
			require.NotContains(t, r.external.failedUntil, old.Revision)
			_, err = db.GetExternalCheckVerification(ctx, 9, 1)
			require.Error(t, err)
		case 3:
			require.Equal(t, 9, calls-before, "old identity gets full opportunity on next sweep")
			require.Nil(t, r.external.historyDeferred)
			verified, err := db.GetExternalCheckVerification(ctx, 9, 1)
			require.NoError(t, err)
			require.Equal(t, "current_open_head", verified.PRScope)
		case 4:
			// The next normal turn is immediately available to fresh checks.
			verified, err := db.GetExternalCheckVerification(ctx, 9, 4)
			require.NoError(t, err)
			require.Equal(t, "current_open_head", verified.PRScope)
		}
	}
	for id := int64(1); id <= 7; id++ {
		v, err := db.GetExternalCheckVerification(ctx, 9, id)
		require.NoError(t, err)
		require.Equal(t, "current_open_head", v.PRScope)
	}
}

// Both lanes can exhaust partial slices in the same normal sweep. One slot
// per lane, FIFO full turns, and an ordinary fresh opportunity between
// history-only full turns keep both classes moving without extra dispatches.
func TestExternalCompetingPartialLanesHaveBoundedFairFullTurns(t *testing.T) {
	logger.InitLogger("error")
	w, rd, err := database.InitDB(filepath.Join(t.TempDir(), "competing.db"))
	require.NoError(t, err)
	db := database.NewDBWrapper(w, rd)
	t.Cleanup(func() { db.StopExternalQueries(); _ = rd.Close(); _ = w.Close() })
	ctx := context.Background()
	seed := func(id int64, at time.Time) {
		ev := externalCheckStateFixture().Observation.Event
		ev.CheckRun.ID = id
		ev.CheckRun.Name = "review"
		ev.CheckRun.HeadSHA = fmt.Sprintf("%040x", id)
		ev.CheckRun.StartedAt = &at
		_, err := db.StoreCheckRunObservation(ctx, ev, fmt.Sprintf("seed-%d", id), at)
		require.NoError(t, err)
	}
	seed(1, time.Now().UTC().Add(-3*time.Hour))
	seed(2, time.Now().UTC().Add(-time.Second))
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	require.NoError(t, r.EnableExternalCheckVerification(db))
	calls := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		h := make(http.Header)
		step, _ := strconv.Atoi(req.URL.Query().Get("mock_step"))
		body := ""
		redirect := func() (*http.Response, error) {
			u := *req.URL
			q := u.Query()
			q.Set("mock_step", strconv.Itoa(step+1))
			u.RawQuery = q.Encode()
			h.Set("Location", u.String())
			return &http.Response{StatusCode: 302, Header: h, Body: io.NopCloser(strings.NewReader(""))}, nil
		}
		switch {
		case req.URL.Path == "/repos/owner/repo":
			body = `{"id":9,"full_name":"owner/repo"}`
		case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"):
			id, err := strconv.ParseInt(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"), 10, 64)
			require.NoError(t, err)
			if (id == 1 || id == 2) && step < 3 {
				return redirect()
			}
			body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":12},"head_sha":"%040x","status":"in_progress"}`, id, id, id)
		case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/commits/"):
			sha := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/commits/"), "/pulls")
			if sha == fmt.Sprintf("%040x", 1) && step < 3 {
				return redirect()
			}
			body = fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, sha)
		default:
			t.Fatalf("unexpected path %s", req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	sweep := func(expected int) {
		before := calls
		r.sweepExternalChecks(ctx)
		require.Equal(t, expected, calls-before)
		require.LessOrEqual(t, calls-before, externalCheckRequestBudget)
	}
	sweep(10)
	require.NotNil(t, r.external.priorityDeferred)
	require.NotNil(t, r.external.historyDeferred)
	pRev, hRev := r.external.priorityDeferred.revision, r.external.historyDeferred.revision
	require.NotEqual(t, pRev, hRev)
	require.NotContains(t, r.external.failedUntil, pRev)
	require.NotContains(t, r.external.failedUntil, hRev)
	sweep(6)
	require.Nil(t, r.external.priorityDeferred)
	require.NotNil(t, r.external.historyDeferred)
	v, err := db.GetExternalCheckVerification(ctx, 9, 2)
	require.NoError(t, err)
	require.Equal(t, "current_open_head", v.PRScope)
	seed(3, time.Now().UTC().Add(-time.Second))
	sweep(3)
	require.NotNil(t, r.external.historyDeferred)
	require.Equal(t, hRev, r.external.historyDeferred.revision)
	v, err = db.GetExternalCheckVerification(ctx, 9, 3)
	require.NoError(t, err)
	require.Equal(t, "current_open_head", v.PRScope)
	sweep(9)
	require.Nil(t, r.external.historyDeferred)
	v, err = db.GetExternalCheckVerification(ctx, 9, 1)
	require.NoError(t, err)
	require.Equal(t, "current_open_head", v.PRScope)
}

func TestExternalDeferredSlotsBoundedDeduplicatedAndNotOverwritten(t *testing.T) {
	e := &externalCheckReconciler{}
	cs := externalCheckCandidateFixtures(3)
	require.True(t, e.deferFullBudget(cs[0], false))
	require.False(t, e.deferFullBudget(cs[1], false), "history slot must not be replaced")
	require.True(t, e.deferFullBudget(cs[0], true), "same revision is already owned")
	require.Nil(t, e.priorityDeferred, "do not duplicate between lanes")
	require.True(t, e.deferFullBudget(cs[1], true))
	require.False(t, e.deferFullBudget(cs[2], true), "priority slot must not be replaced")
	require.Equal(t, cs[0].Revision, e.nextWide().revision)
	e.clearDeferred(e.historyDeferred)
	require.Equal(t, cs[1].Revision, e.nextWide().revision)
	e.clearDeferred(e.priorityDeferred)
	require.Nil(t, e.nextWide())
}

// A full-width deferred attempt that still cannot fit must be cooled and
// released so subsequent new and historical identities continue to progress.
func TestExternalHistoricalDeferredOverFullBudgetDoesNotPinLaterChecks(t *testing.T) {
	logger.InitLogger("error")
	w, rd, err := database.InitDB(filepath.Join(t.TempDir(), "overfull.db"))
	require.NoError(t, err)
	db := database.NewDBWrapper(w, rd)
	t.Cleanup(func() { db.StopExternalQueries(); _ = rd.Close(); _ = w.Close() })
	ctx := context.Background()
	seed := func(id int64, at time.Time) {
		ev := externalCheckStateFixture().Observation.Event
		ev.CheckRun.ID = id
		ev.CheckRun.Name = "review"
		ev.CheckRun.HeadSHA = fmt.Sprintf("%040x", id)
		ev.CheckRun.StartedAt = &at
		_, err := db.StoreCheckRunObservation(ctx, ev, fmt.Sprintf("seed-%d", id), at)
		require.NoError(t, err)
	}
	seed(1, time.Now().UTC().Add(-3*time.Hour))
	seed(2, time.Now().UTC().Add(-time.Second))
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	require.NoError(t, r.EnableExternalCheckVerification(db))
	calls := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		h := make(http.Header)
		step, _ := strconv.Atoi(req.URL.Query().Get("mock_step"))
		body := ""
		redirect := func() (*http.Response, error) {
			u := *req.URL
			q := u.Query()
			q.Set("mock_step", strconv.Itoa(step+1))
			u.RawQuery = q.Encode()
			h.Set("Location", u.String())
			return &http.Response{StatusCode: 302, Header: h, Body: io.NopCloser(strings.NewReader(""))}, nil
		}
		switch {
		case req.URL.Path == "/repos/owner/repo":
			body = `{"id":9,"full_name":"owner/repo"}`
		case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"):
			id, err := strconv.ParseInt(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"), 10, 64)
			require.NoError(t, err)
			if id == 1 && step < 3 {
				return redirect()
			}
			body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":12},"head_sha":"%040x","status":"in_progress"}`, id, id, id)
		case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/commits/"):
			sha := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/commits/"), "/pulls")
			state := "open"
			if sha == fmt.Sprintf("%040x", 1) {
				state = "closed"
				if step < 3 {
					return redirect()
				}
			}
			body = fmt.Sprintf(`[{"number":1,"state":"%s","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, state, sha)
		case req.URL.Path == "/repos/owner/repo/pulls":
			if step < 3 {
				return redirect()
			}
			body = "[]"
		default:
			t.Fatalf("unexpected path %s", req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	sweep := func() {
		before := calls
		r.sweepExternalChecks(ctx)
		require.LessOrEqual(t, calls-before, externalCheckRequestBudget)
	}
	sweep()
	require.NotNil(t, r.external.historyDeferred)
	rev := r.external.historyDeferred.revision
	require.NotContains(t, r.external.failedUntil, rev)
	seed(3, time.Now().UTC().Add(-time.Second))
	sweep()
	require.Nil(t, r.external.historyDeferred)
	require.True(t, r.external.failedUntil[rev].After(time.Now()))
	_, err = db.GetExternalCheckVerification(ctx, 9, 1)
	require.Error(t, err)
	sweep()
	v, err := db.GetExternalCheckVerification(ctx, 9, 3)
	require.NoError(t, err)
	require.Equal(t, "current_open_head", v.PRScope)
}

// Exact low-core quota edge: only two requests per 15-minute turn, with a
// new eligible observation each sweep. Cold terminal identities cost two
// (repository + check); neither working lane can use a split one-request cap.
func TestExternalTwoRequestTurnsPreserveHistoricalAndFreshProgress(t *testing.T) {
	logger.InitLogger("error")
	w, rd, err := database.InitDB(filepath.Join(t.TempDir(), "tiny-budget.db"))
	require.NoError(t, err)
	db := database.NewDBWrapper(w, rd)
	t.Cleanup(func() { db.StopExternalQueries(); _ = rd.Close(); _ = w.Close() })
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	logical := now
	seed := func(id int64, at time.Time) {
		event := externalCheckStateFixture().Observation.Event
		event.CheckRun.ID = id
		event.CheckRun.Name = "review"
		event.CheckRun.HeadSHA = fmt.Sprintf("%040x", id)
		event.CheckRun.StartedAt = &at
		wrote, err := db.StoreCheckRunObservation(ctx, event, fmt.Sprintf("tiny-%d", id), at)
		require.NoError(t, err)
		require.True(t, wrote)
	}
	old := now.Add(-3 * time.Hour)
	seed(1, old)
	seed(2, old.Add(time.Minute))
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	require.NoError(t, r.EnableExternalCheckVerification(db))
	r.externalClock = func() time.Time { return logical }
	reset := now.Add(time.Hour)
	r.observeExternalCoreRate(coreHeaders(5000, 1008, reset), now)
	calls := 0
	turnRemaining, turnStart := int64(1008), 0
	var checked []int64
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		require.Equal(t, "GET", req.Method)
		body := `{"id":9,"full_name":"owner/repo"}`
		if req.URL.Path != "/repos/owner/repo" {
			id, err := strconv.ParseInt(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"), 10, 64)
			require.NoError(t, err)
			checked = append(checked, id)
			body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":12},"head_sha":"%040x","status":"completed","conclusion":"success","completed_at":%q}`, id, id, id, logical.Format(time.RFC3339Nano))
		}
		return &http.Response{StatusCode: 200, Header: coreHeaders(5000, turnRemaining-int64(calls-turnStart), reset), Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	for turn := 0; turn < 4; turn++ {
		logical = now.Add(time.Duration(turn) * 15 * time.Minute)
		seed(int64(101+turn), logical.Add(-time.Second))
		before := calls
		// Other core consumers can use an unused share; keep the provider's
		// observed two-request per-turn allowance deterministic in the old
		// negative comparator too, without increasing remaining quota.
		turnRemaining, turnStart = 1008-int64(2*turn), before
		r.observeExternalCoreRate(coreHeaders(5000, turnRemaining, reset), logical)
		require.Equal(t, 2, r.externalDispatchAllowance(logical), "exact two-request quota on every ordinary turn")
		r.sweepExternalChecks(ctx)
		require.LessOrEqual(t, calls-before, 2)
	}
	require.Equal(t, []int64{101, 1, 103, 2}, checked, "each lane must get a full cold lookup opportunity")
	require.Equal(t, 8, calls)
	for _, id := range checked {
		v, err := db.GetExternalCheckVerification(ctx, 9, id)
		require.NoError(t, err)
		require.Equal(t, "completed", v.Status)
	}
	require.Equal(t, int64(1000), r.externalCoreRate.remaining, "reserve is never spent")
	require.Nil(t, r.external.priorityDeferred)
	require.Nil(t, r.external.historyDeferred)
}
