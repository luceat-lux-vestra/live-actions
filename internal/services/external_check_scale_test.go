package services

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func coreHeaders(limit, remaining int64, reset time.Time) http.Header {
	h := make(http.Header)
	h.Set("X-RateLimit-Resource", "core")
	h.Set("X-RateLimit-Limit", strconv.FormatInt(limit, 10))
	h.Set("X-RateLimit-Remaining", strconv.FormatInt(remaining, 10))
	h.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
	return h
}

func TestExternalScaleFortyTwoIndependentHeadsTwelveRepositories(t *testing.T) {
	for _, layout := range []string{"interleaved", "repo-major-skew"} {
		t.Run(layout, func(t *testing.T) { testExternalScaleBurst(t, layout) })
	}
}
func testExternalScaleBurst(t *testing.T, layout string) {
	logger.InitLogger("error")
	w, rd, err := database.InitDB(filepath.Join(t.TempDir(), "burst.db"))
	require.NoError(t, err)
	db := database.NewDBWrapper(w, rd)
	t.Cleanup(func() { db.StopExternalQueries(); _ = rd.Close(); _ = w.Close() })
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	logical := now
	old := now.Add(-20 * time.Minute)
	// Exercise both evenly interleaved and genuinely repository-major
	// uneven insertion order. The latter places ten identities in the
	// first repository and one in the last, not implicit round robin.
	repoOf := func(id int64) int64 { return externalScaleBurstRepo(t, layout, id) }
	for id := int64(1); id <= 42; id++ {
		evt := externalCheckStateFixture().Observation.Event
		evt.Repository.ID = repoOf(id)
		evt.Repository.FullName = fmt.Sprintf("owner/repo%d", evt.Repository.ID)
		evt.CheckRun.ID = id
		evt.CheckRun.HeadSHA = fmt.Sprintf("%040x", id)
		evt.CheckRun.App.ID = 1000 + id%5 // provider-neutral arbitrary app IDs
		evt.CheckRun.StartedAt = &old
		evt.CheckRun.Name = "new-service"
		_, err := db.StoreCheckRunObservation(ctx, evt, fmt.Sprintf("burst-%d", id), old)
		require.NoError(t, err)
	}
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	require.NoError(t, r.EnableExternalCheckVerification(db))
	reset := now.Add(time.Hour)
	r.externalClock = func() time.Time { return logical }
	r.observeExternalCoreRate(coreHeaders(5000, 4500, reset), now)
	paces := 0
	r.externalDispatchWait = func(ctx context.Context, d time.Duration) error {
		require.Positive(t, d)
		require.LessOrEqual(t, d, time.Second)
		paces++
		logical = logical.Add(d)
		return ctx.Err() // fake pacing: no production or network call
	}
	dispatched := 0
	repos := map[int64]int{}
	uniqueChecks := map[int64]bool{}
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		dispatched++
		return externalScaleBurstResponse(t, req, repoOf, repos, uniqueChecks, old, reset, dispatched)
	})
	total := 0
	bestFresh, bestCurrentFresh := 0, 0
	firstCompleteSweep := 0
	sweepsWithDispatch := 0
	for sweep := 1; sweep <= 4; sweep++ {
		logical = now.Add(time.Duration(sweep-1) * 15 * time.Minute)
		before := dispatched
		repos = map[int64]int{}
		r.sweepExternalChecks(ctx)
		require.LessOrEqual(t, dispatched-before, externalCheckMaxDispatch)
		if dispatched > before {
			sweepsWithDispatch++
		}
		for _, count := range repos {
			require.Equal(t, 1, count, "repository lookup cache must be per sweep")
		}
		if sweep == 1 {
			require.GreaterOrEqual(t, len(repos), 4, "priority spreads across repositories before repeats")
		}
		var fresh, currentFresh int
		total, fresh, currentFresh = inspectExternalScaleBurst(ctx, t, db, repoOf, logical)
		if total == 42 && firstCompleteSweep == 0 {
			firstCompleteSweep = sweep
		}
		bestFresh = max(bestFresh, fresh)
		bestCurrentFresh = max(bestCurrentFresh, currentFresh)
		t.Logf("sweep %d +%dm dispatch=%d verified=%d fresh30m=%d currentFresh=%d", sweep, (sweep-1)*15, dispatched-before, total, fresh, currentFresh)
		if total == 42 && currentFresh == 24 {
			break
		}
	}
	require.Equal(t, 42, total)
	require.Positive(t, firstCompleteSweep)
	require.LessOrEqual(t, firstCompleteSweep, 3, "all observed identities checked by the third 15m sweep")
	require.Equal(t, 24, bestCurrentFresh, "all eligible open heads simultaneously fresh by fourth sweep without increasing TTL")
	require.Len(t, uniqueChecks, 42)
	require.Less(t, dispatched, 42*5)
	require.Equal(t, dispatched-sweepsWithDispatch, paces, "deterministic clock paces every dispatch after the first in each expanded sweep")
	t.Logf("42 distinct HEAD, 12 repositories; total dispatches=%d paced=%d", dispatched, paces)
}

func externalScaleBurstRepo(t *testing.T, layout string, id int64) int64 {
	t.Helper()
	if layout == "interleaved" {
		return 100 + ((id - 1) % 12)
	}
	for repo, count := range []int64{10, 6, 4, 4, 3, 3, 3, 2, 2, 2, 2, 1} {
		if id <= count {
			return 100 + int64(repo)
		}
		id -= count
	}
	t.Fatalf("out of fixture identity range")
	return 0
}

func externalScaleBurstResponse(t *testing.T, req *http.Request, repoOf func(int64) int64, repos map[int64]int, uniqueChecks map[int64]bool, old, reset time.Time, dispatched int) (*http.Response, error) {
	t.Helper()
	require.Equal(t, "GET", req.Method)
	require.Equal(t, "api.github.com", req.URL.Host)
	parts := strings.Split(strings.TrimPrefix(req.URL.Path, "/"), "/")
	require.GreaterOrEqual(t, len(parts), 3)
	repoID, err := strconv.ParseInt(strings.TrimPrefix(parts[2], "repo"), 10, 64)
	require.NoError(t, err)
	var body string
	switch {
	case len(parts) == 3:
		repos[repoID]++
		body = fmt.Sprintf(`{"id":%d,"full_name":"owner/repo%d"}`, repoID, repoID)
	case len(parts) == 5 && parts[3] == "check-runs":
		id, err := strconv.ParseInt(parts[4], 10, 64)
		require.NoError(t, err)
		require.Equal(t, repoID, repoOf(id))
		uniqueChecks[id] = true
		base := fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo%d/check-runs/%d","id":%d,"app":{"id":%d},"head_sha":"%040x"`, repoID, id, id, 1000+id%5, id)
		if id%7 == 0 {
			body = base + fmt.Sprintf(`,"status":"completed","conclusion":"success","completed_at":%q}`, old.Add(time.Minute).Format(time.RFC3339Nano))
		} else {
			body = base + `,"status":"in_progress"}`
		}
	case len(parts) == 6 && parts[3] == "commits" && parts[5] == "pulls":
		id, err := strconv.ParseInt(parts[4], 16, 64)
		require.NoError(t, err)
		require.Equal(t, repoOf(id), repoID)
		if id%3 == 0 {
			body = "[]"
		} else {
			body = fmt.Sprintf(`[{"number":%d,"state":"open","base":{"repo":{"id":%d}},"head":{"sha":"%040x"}}]`, id, repoID, id)
		}
	case len(parts) == 4 && parts[3] == "pulls":
		body = externalScaleBurstOpenEntries(repoID, repoOf)
	default:
		t.Fatalf("unexpected request %s", req.URL.Path)
	}
	return &http.Response{StatusCode: 200, Header: coreHeaders(5000, 4500-int64(dispatched), reset), Body: io.NopCloser(strings.NewReader(body))}, nil
}

func externalScaleBurstOpenEntries(repoID int64, repoOf func(int64) int64) string {
	var entries []string
	for id := int64(1); id <= 42; id++ {
		if repoOf(id) == repoID && id%3 != 0 && id%7 != 0 {
			entries = append(entries, fmt.Sprintf(`{"number":%d,"state":"open","base":{"repo":{"id":%d}},"head":{"sha":"%040x"}}`, id, repoID, id))
		}
	}
	return "[" + strings.Join(entries, ",") + "]"
}

func inspectExternalScaleBurst(ctx context.Context, t *testing.T, db database.DatabaseInterface, repoOf func(int64) int64, logical time.Time) (int, int, int) {
	t.Helper()
	total, fresh, currentFresh := 0, 0, 0
	for id := int64(1); id <= 42; id++ {
		v, err := db.GetExternalCheckVerification(ctx, repoOf(id), id)
		if err != nil {
			continue
		}
		total++
		if v.VerifiedAt.After(logical.Add(-30 * time.Minute)) {
			fresh++
			if v.PRScope == "current_open_head" {
				currentFresh++
			}
		}
		if id%7 == 0 {
			require.Equal(t, "completed", v.Status)
		} else if id%3 == 0 {
			require.Equal(t, "unassociated", v.PRScope)
		} else {
			require.Equal(t, "current_open_head", v.PRScope)
		}
	}
	return total, fresh, currentFresh
}

func TestExternalScaleCoreBudgetMissingLowAndBackoff(t *testing.T) {
	r, err := NewRunReconciler(nil, "github.com", "mock", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	now := time.Now().UTC()
	reset := now.Add(time.Hour)
	require.Equal(t, 10, r.externalDispatchAllowance(now))
	r.observeExternalCoreRate(coreHeaders(5000, 4500, reset), now)
	require.Equal(t, 40, r.externalDispatchAllowance(now))
	r.observeExternalCoreRate(coreHeaders(5000, 1003, reset), now)
	require.LessOrEqual(t, r.externalDispatchAllowance(now), 1)
	r.observeExternalCoreRate(coreHeaders(5000, 4999, reset), now)
	require.LessOrEqual(t, r.externalDispatchAllowance(now), 1, "same window cannot regain quota")
	r.observeExternalCoreRate(make(http.Header), now)
	require.LessOrEqual(t, r.externalDispatchAllowance(now), 2, "missing headers cannot erase low reserve")
	r.observeExternalCoreRate(coreHeaders(10000, 9900, reset), now)
	require.Zero(t, r.externalDispatchAllowance(now), "incompatible same-window limit does not erase stricter reserve")
	r.observeExternalCoreRate(coreHeaders(5000, 4900, reset), now)
	require.Zero(t, r.externalDispatchAllowance(now), "mixed limit remains held until reset")
	r.observeExternalCoreRate(coreHeaders(5000, 1000, reset), now)
	require.Zero(t, r.externalDispatchAllowance(now))
	require.Equal(t, 10, r.externalDispatchAllowance(reset.Add(time.Second)), "expired quota evidence falls back")
	r.observeExternalCoreRate(coreHeaders(5000, 4499, reset.Add(time.Minute)), now)
	require.Equal(t, 40, r.externalDispatchAllowance(now))
	r.interval = time.Minute
	require.Equal(t, 10, r.externalDispatchAllowance(now), "short cadence must not expand")
}

func externalScaleBatchEntry(id int64, app int64, status string) string {
	return fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":%d},"head_sha":%q,"status":%q}`, id, id, app, externalCheckTestHead, status)
}

func externalScaleBatchResponse(t *testing.T, req *http.Request, mode string) (*http.Response, error) {
	t.Helper()
	require.Equal(t, "all", req.URL.Query().Get("filter"))
	first, second := externalScaleBatchEntry(41, 12, "in_progress"), externalScaleBatchEntry(42, 12, "in_progress")
	switch mode {
	case "http-500":
		return &http.Response{StatusCode: 500, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("mock-sensitive-error-body"))}, nil
	case "transport-error":
		return nil, errors.New("mock-sensitive-error-text")
	case "missing":
		second = ""
	case "duplicate":
		second = second + "," + second
	case "wrong-app":
		second = externalScaleBatchEntry(42, 999, "in_progress")
	case "bad-status":
		second = externalScaleBatchEntry(42, 12, "invented")
	}
	if second != "" {
		first += "," + second
	}
	body := `{"check_runs":[` + first + `]}`
	return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
}

func TestExternalScaleBatchPositiveAndMissingFallback(t *testing.T) {
	logger.InitLogger("error")
	for _, mode := range []string{"positive", "missing", "duplicate", "wrong-app", "bad-status", "http-500", "transport-error"} {
		t.Run(mode, func(t *testing.T) {
			core, observedLogs := observer.New(zap.InfoLevel)
			oldLogger := logger.Logger
			logger.Logger = zap.New(core)
			t.Cleanup(func() { logger.Logger = oldLogger })
			r, err := NewRunReconciler(nil, "github.com", "mock-only", time.Minute, time.Hour, nil)
			require.NoError(t, err)
			store := &externalCheckTestStore{candidates: externalCheckCandidateFixtures(2)}
			require.NoError(t, r.EnableExternalCheckVerification(store))
			calls := map[string]int{}
			r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				p := req.URL.Path
				calls[p]++
				var body string
				switch {
				case p == "/repos/owner/repo":
					body = `{"id":9,"full_name":"owner/repo"}`
				case strings.HasSuffix(p, "/check-runs"):
					return externalScaleBatchResponse(t, req, mode)
				case p == "/repos/owner/repo/check-runs/41":
					body = externalScaleBatchEntry(41, 12, "in_progress")
				case p == "/repos/owner/repo/check-runs/42":
					body = externalScaleBatchEntry(42, 12, "in_progress")
				case strings.HasSuffix(p, "/pulls"):
					body = fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":9}},"head":{"sha":%q}}]`, externalCheckTestHead)
				default:
					t.Fatalf("unexpected %s", p)
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			r.sweepExternalChecks(context.Background())
			require.Len(t, store.verified, 2)
			require.Equal(t, 1, calls["/repos/owner/repo"])
			require.Equal(t, 1, calls["/repos/owner/repo/commits/"+externalCheckTestHead+"/check-runs"])
			require.Equal(t, 1, calls["/repos/owner/repo/commits/"+externalCheckTestHead+"/pulls"])
			wantFallback := 1
			if mode == "positive" {
				wantFallback = 0
			}
			require.Equal(t, wantFallback, calls["/repos/owner/repo/check-runs/42"])
			wantErrors := 0
			if mode == "http-500" || mode == "transport-error" {
				wantErrors = 1
			}
			require.Equal(t, wantErrors, calls["/repos/owner/repo/check-runs/41"])
			logs := observedLogs.FilterMessage("External check verification sweep completed").All()
			require.Len(t, logs, 1)
			require.EqualValues(t, wantErrors, logs[0].ContextMap()["batch_fallback_errors"])
			require.NotContains(t, fmt.Sprint(observedLogs.All()), "mock-sensitive-error")
			for _, v := range store.verified {
				require.Equal(t, "current_open_head", v.PRScope)
				require.Equal(t, "in_progress", v.Status)
			}
		})
	}
}

func TestExternalScaleTerminalMaintenanceCannotMonopolizeWorkingLanes(t *testing.T) {
	logger.InitLogger("error")
	w, rd, err := database.InitDB(filepath.Join(t.TempDir(), "terminal.db"))
	require.NoError(t, err)
	db := database.NewDBWrapper(w, rd)
	t.Cleanup(func() { db.StopExternalQueries(); _ = rd.Close(); _ = w.Close() })
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	old := now.Add(-30 * time.Hour)
	for id := int64(1); id <= 12; id++ {
		event := externalCheckStateFixture().Observation.Event
		event.CheckRun.ID = id
		event.CheckRun.Name = "review"
		event.CheckRun.HeadSHA = fmt.Sprintf("%040x", id)
		event.CheckRun.StartedAt = &old
		_, err := db.StoreCheckRunObservation(ctx, event, fmt.Sprintf("terminal-%d", id), old)
		require.NoError(t, err)
	}
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	cs, err := db.ListExternalCheckVerificationCandidates(ctx, now, now, 0, upper, 20, true)
	require.NoError(t, err)
	require.Len(t, cs, 12)
	for _, c := range cs {
		ev := c.State.Observation.Event
		done := old.Add(time.Minute)
		v := models.ExternalCheckVerification{RepositoryID: ev.Repository.ID, CheckRunID: ev.CheckRun.ID, AppID: ev.CheckRun.App.ID, HeadSHA: ev.CheckRun.HeadSHA,
			FirstObservation: c.State.FirstObservationID, ObservationID: c.State.Observation.ID, ObservationRevision: c.Revision,
			LastReceivedAt: c.State.LastReceivedAt, VerifiedAt: now.Add(-26 * time.Hour), Status: "completed", Conclusion: "success", CompletedAt: &done}
		wrote, err := db.StoreExternalCheckVerification(ctx, c, v)
		require.NoError(t, err)
		require.True(t, wrote)
	}
	// Keep at least one old unverified check and one fresh arrival in front of
	// the 12 due terminal rechecks.
	for _, id := range []int64{13, 14} {
		event := externalCheckStateFixture().Observation.Event
		event.CheckRun.ID = id
		event.CheckRun.Name = "review"
		event.CheckRun.HeadSHA = fmt.Sprintf("%040x", id)
		at := old
		if id == 14 {
			at = now.Add(-time.Minute)
		}
		event.CheckRun.StartedAt = &at
		_, err := db.StoreCheckRunObservation(ctx, event, fmt.Sprintf("active-%d", id), at)
		require.NoError(t, err)
	}
	r, err := NewRunReconciler(nil, "github.com", "mock", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	require.NoError(t, r.EnableExternalCheckVerification(db))
	var checked []int64
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		var body string
		switch {
		case req.URL.Path == "/repos/owner/repo":
			body = `{"id":9,"full_name":"owner/repo"}`
		case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"):
			id, err := strconv.ParseInt(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"), 10, 64)
			require.NoError(t, err)
			checked = append(checked, id)
			base := fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":12},"head_sha":"%040x"`, id, id, id)
			if id <= 12 {
				body = base + fmt.Sprintf(`,"status":"completed","conclusion":"success","completed_at":%q}`, old.Add(time.Minute).Format(time.RFC3339Nano))
			} else {
				body = base + `,"status":"in_progress"}`
			}
		case strings.HasSuffix(req.URL.Path, "/pulls") && strings.Contains(req.URL.Path, "/commits/"):
			sha := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/commits/"), "/pulls")
			body = fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":9}},"head":{"sha":%q}}]`, sha)
		case req.URL.Path == "/repos/owner/repo/pulls":
			body = "[]"
		default:
			t.Fatalf("unexpected %s", req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	r.sweepExternalChecks(ctx)
	require.GreaterOrEqual(t, len(checked), 2)
	require.Equal(t, []int64{14, 13}, checked[:2], "fresh and historical active checks precede terminal maintenance")
	require.Len(t, checked, 3, "one due terminal recheck uses actual spare capacity, never before active work")
	require.LessOrEqual(t, checked[2], int64(12))
	for _, id := range []int64{13, 14} {
		v, err := db.GetExternalCheckVerification(ctx, 9, id)
		require.NoError(t, err)
		require.Equal(t, "current_open_head", v.PRScope)
	}
	require.Nil(t, r.external.historyDeferred)
}

func TestExternalScaleExpandedLostHeadersAndReserveStopActualDispatch(t *testing.T) {
	logger.InitLogger("error")
	for _, mode := range []string{"missing", "missing-then-valid", "error", "shrink", "cold-shrink", "low"} {
		t.Run(mode, func(t *testing.T) {
			r, err := NewRunReconciler(nil, "github.com", "mock", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			require.NoError(t, r.EnableExternalCheckVerification(&externalCheckTestStore{}))
			now := time.Now().UTC()
			reset := now.Add(time.Hour)
			if mode != "cold-shrink" {
				r.observeExternalCoreRate(coreHeaders(5000, 4500, reset), now)
			}
			r.externalDispatchWait = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }
			dispatch := 0
			wire := newExternalSweepTransport(r, externalCheckMockTransport(func(_ *http.Request) (*http.Response, error) {
				dispatch++
				return externalScaleReserveResponse(mode, dispatch, reset)
			}), r.externalDispatchAllowance(now))
			client := *r.client
			client.Transport = wire
			want := 10
			if mode == "low" {
				want = 1
			}
			if mode == "shrink" || mode == "cold-shrink" {
				want = 4
			}
			for i := 0; i < want; i++ {
				_, err := r.fetchReconciliationWithClient(context.Background(), &client, r.apiBase+"/repos/owner/repo")
				if mode == "error" {
					require.ErrorContains(t, err, "inert transport failure")
				} else {
					require.NoError(t, err)
				}
			}
			_, err = r.fetchReconciliationWithClient(context.Background(), &client, r.apiBase+"/repos/owner/repo")
			expectedErr := errExternalCheckEffectiveBudget
			if mode == "low" {
				expectedErr = errExternalCheckRateReserve
			}
			require.ErrorIs(t, err, expectedErr)
			require.Equal(t, want, dispatch)
			if mode == "missing" || mode == "error" || mode == "missing-then-valid" {
				require.EqualValues(t, 4490, r.externalCoreRate.remaining, "each delegated dispatch is charged once")
			}
			if mode == "missing" || mode == "error" {
				require.False(t, r.externalCoreRate.trusted)
			}
		})
	}
}

func externalScaleReserveResponse(mode string, dispatch int, reset time.Time) (*http.Response, error) {
	h := make(http.Header)
	switch mode {
	case "low":
		h = coreHeaders(5000, 1000, reset)
	case "shrink", "cold-shrink":
		h = coreHeaders(5000, 1013-int64(dispatch), reset)
	case "missing-then-valid":
		if dispatch > 1 {
			h = coreHeaders(5000, 4500-int64(dispatch), reset)
		}
	case "error":
		return nil, fmt.Errorf("inert transport failure without response")
	}
	return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader("{}"))}, nil
}

func TestExternalScaleWallDeadlineDefersPartialWidthAndCoolsFullWidth(t *testing.T) {
	logger.InitLogger("error")
	r, err := NewRunReconciler(nil, "github.com", "mock", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	store := &externalCheckTestStore{candidates: externalCheckCandidateFixtures(2)}
	require.NoError(t, r.EnableExternalCheckVerification(store))
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(errExternalCheckSweepDeadline)
	c := store.candidates[0]
	advance, stop := r.processExternalCheckCandidate(ctx, c, r.client, 4, 40, false, newExternalSweepCache())
	require.True(t, advance)
	require.True(t, stop)
	require.NotNil(t, r.external.historyDeferred)
	require.NotContains(t, r.external.failedUntil, c.Revision)
	c = store.candidates[1]
	advance, stop = r.processExternalCheckCandidate(ctx, c, r.client, 40, 40, true, newExternalSweepCache())
	require.True(t, advance)
	require.True(t, stop)
	require.Contains(t, r.external.failedUntil, c.Revision)
	require.WithinDuration(t, time.Now().Add(time.Minute), r.external.failedUntil[c.Revision], time.Second)
	require.Empty(t, store.verified)
}

func TestExternalScaleSlowClockDoesNotDemandRedundantPacing(t *testing.T) {
	r, err := NewRunReconciler(nil, "github.com", "mock", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	require.NoError(t, r.EnableExternalCheckVerification(&externalCheckTestStore{}))
	buildTime := time.Now().UTC()
	logical := buildTime
	reset := buildTime.Add(time.Hour)
	r.externalClock = func() time.Time { return logical }
	r.observeExternalCoreRate(coreHeaders(5000, 4500, reset), logical)
	waits := 0
	r.externalDispatchWait = func(context.Context, time.Duration) error { waits++; return nil }
	var dispatchTimes []time.Time
	wire := newExternalSweepTransport(r, externalCheckMockTransport(func(_ *http.Request) (*http.Response, error) {
		dispatchTimes = append(dispatchTimes, logical)
		logical = logical.Add(2 * time.Second)
		return &http.Response{StatusCode: 200, Header: coreHeaders(5000, 4500-int64(len(dispatchTimes)), reset), Body: io.NopCloser(strings.NewReader("{}"))}, nil
	}), 40)
	client := *r.client
	client.Transport = wire
	for i := 0; i < 3; i++ {
		_, err := r.fetchReconciliationWithClient(context.Background(), &client, r.apiBase+"/repos/owner/repo")
		require.NoError(t, err)
	}
	require.Zero(t, waits)
	for i := 1; i < len(dispatchTimes); i++ {
		require.GreaterOrEqual(t, dispatchTimes[i].Sub(dispatchTimes[i-1]), time.Second)
	}
}

func TestExternalScaleLowQuotaPriorityStillProgresses(t *testing.T) {
	for _, budget := range []int{3, 6} {
		t.Run(fmt.Sprintf("budget=%d", budget), func(t *testing.T) {
			logger.InitLogger("error")
			w, rd, err := database.InitDB(filepath.Join(t.TempDir(), "low.db"))
			require.NoError(t, err)
			db := database.NewDBWrapper(w, rd)
			t.Cleanup(func() { db.StopExternalQueries(); _ = rd.Close(); _ = w.Close() })
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Millisecond)
			logical := now
			reset := now.Add(time.Hour)
			for _, id := range []int64{1, 2} {
				ev := externalCheckStateFixture().Observation.Event
				ev.CheckRun.ID = id
				ev.CheckRun.Name = "review"
				ev.CheckRun.HeadSHA = fmt.Sprintf("%040x", id)
				at := now.Add(-3 * time.Hour)
				if id == 2 {
					at = now.Add(-time.Minute)
				}
				ev.CheckRun.StartedAt = &at
				_, err := db.StoreCheckRunObservation(ctx, ev, fmt.Sprintf("low-%d", id), at)
				require.NoError(t, err)
			}
			r, err := NewRunReconciler(nil, "github.com", "mock", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			require.NoError(t, r.EnableExternalCheckVerification(db))
			r.externalClock = func() time.Time { return logical }
			remaining := int64(1000 + 4*budget)
			r.observeExternalCoreRate(coreHeaders(5000, remaining, reset), now)
			require.Equal(t, budget, r.externalDispatchAllowance(now))
			dispatch := 0
			var checked []int64
			r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				dispatch++
				remaining--
				var body string
				if req.URL.Path == "/repos/owner/repo" {
					body = `{"id":9,"full_name":"owner/repo"}`
				} else {
					id, err := strconv.ParseInt(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"), 10, 64)
					require.NoError(t, err)
					checked = append(checked, id)
					body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":12},"head_sha":"%040x","status":"completed","conclusion":"success","completed_at":%q}`, id, id, id, now.Format(time.RFC3339Nano))
				}
				return &http.Response{StatusCode: 200, Header: coreHeaders(5000, remaining, reset), Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			r.sweepExternalChecks(ctx)
			require.LessOrEqual(t, dispatch, budget)
			_, err = db.GetExternalCheckVerification(ctx, 9, 1)
			require.NoError(t, err, "history must progress under low quota")
			if budget == 3 {
				require.NotNil(t, r.external.priorityDeferred, "small priority lane gets a real partial attempt and reserves exact revision")
				_, err = db.GetExternalCheckVerification(ctx, 9, 2)
				require.Error(t, err)
				logical = now.Add(15 * time.Minute)
				before := dispatch
				allow := r.externalDispatchAllowance(logical)
				r.sweepExternalChecks(ctx)
				require.LessOrEqual(t, dispatch-before, allow)
			} else {
				require.NotEmpty(t, checked)
				require.EqualValues(t, 2, checked[0], "new check first despite quota below eight")
			}
			v, err := db.GetExternalCheckVerification(ctx, 9, 2)
			require.NoError(t, err)
			require.Equal(t, "completed", v.Status)
		})
	}
}

// A new delivery can become durable after a cached API page was read while
// retaining the exact same stored receipt millisecond. The historical lane
// deliberately requeries after priority writes, so it can see the new revision
// even though the first-observation scan bound is frozen.
func TestExternalScaleCacheCannotVerifyNewRevisionWithPriorSameMillisecondPage(t *testing.T) {
	for _, variant := range []string{"associated-page", "common-open-page"} {
		t.Run(variant, func(t *testing.T) {
			logger.InitLogger("error")
			w, rd, err := database.InitDB(filepath.Join(t.TempDir(), "revision.db"))
			require.NoError(t, err)
			db := database.NewDBWrapper(w, rd)
			t.Cleanup(func() { db.StopExternalQueries(); _ = rd.Close(); _ = w.Close() })
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Millisecond)
			started := now.Add(-time.Minute)
			event := externalCheckStateFixture().Observation.Event
			event.CheckRun.StartedAt = &started
			event.CheckRun.Name = "review"
			for _, id := range []int64{41, 42} {
				event.CheckRun.ID = id
				wrote, err := db.StoreCheckRunObservation(ctx, event, fmt.Sprintf("original-%d", id), now)
				require.NoError(t, err)
				require.True(t, wrote)
			}
			r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			require.NoError(t, r.EnableExternalCheckVerification(db))
			r.externalClock = func() time.Time { return now }
			calls := map[string]int{}
			changed := false
			entry := func(id int64, status string) string {
				return fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":12},"head_sha":%q,"status":%q}`, id, id, externalCheckTestHead, status)
			}
			open := fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":9}},"head":{"sha":%q}}]`, externalCheckTestHead)
			closed := fmt.Sprintf(`[{"number":1,"state":"closed","merged_at":null,"base":{"repo":{"id":9}},"head":{"sha":%q}}]`, externalCheckTestHead)
			mutate := func() {
				require.False(t, changed)
				event.CheckRun.ID = 41
				wrote, err := db.StoreCheckRunObservation(ctx, event, "delayed-same-millisecond", now.Add(100*time.Microsecond))
				require.NoError(t, err)
				require.True(t, wrote)
				changed = true
			}
			batchPath := "/repos/owner/repo/commits/" + externalCheckTestHead + "/check-runs"
			assocPath := "/repos/owner/repo/commits/" + externalCheckTestHead + "/pulls"
			openPath := "/repos/owner/repo/pulls"
			individualPath := "/repos/owner/repo/check-runs/41"
			r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				require.Equal(t, "GET", req.Method)
				p := req.URL.Path
				calls[p]++
				return externalScaleRevisionResponse(t, variant, p, changed, mutate, entry, open, closed)
			})
			r.sweepExternalChecks(ctx)
			require.True(t, changed)
			observations, err := db.ListCheckRunObservations(ctx, 9, 41, 0, 10)
			require.NoError(t, err)
			require.Len(t, observations, 2)
			require.Equal(t, observations[0].ReceivedAt, observations[1].ReceivedAt)
			require.Greater(t, observations[1].ID, observations[0].ID)
			v, err := db.GetExternalCheckVerification(ctx, 9, 41)
			require.NoError(t, err)
			require.Equal(t, observations[1].ID, v.ObservationRevision)
			if v.Status != "queued" {
				t.Errorf("new revision reused earlier batch status: %s", v.Status)
			}
			if v.PRScope != "obsolete" {
				t.Errorf("new revision reused earlier open PR evidence: %s", v.PRScope)
			}
			require.Equal(t, now, v.VerifiedAt, "stored clock equality must not mask page ordering")
			require.Equal(t, 1, calls[batchPath])
			require.Equal(t, 1, calls[individualPath])
			require.Equal(t, 2, calls[assocPath])
			wantOpen := 1
			if variant == "common-open-page" {
				wantOpen = 2
			}
			require.Equal(t, wantOpen, calls[openPath])
			require.Equal(t, 1, calls["/repos/owner/repo"], "stable repository identity reuse is preserved")
			require.Equal(t, "in_progress", observations[1].Event.CheckRun.Status, "raw observation remains unchanged")
			total := 0
			for _, n := range calls {
				total += n
			}
			require.LessOrEqual(t, total, externalCheckRequestBudget)
		})
	}
}

func externalScaleRevisionResponse(t *testing.T, variant, p string, changed bool, mutate func(), entry func(int64, string) string, open, closed string) (*http.Response, error) {
	t.Helper()
	batchPath := "/repos/owner/repo/commits/" + externalCheckTestHead + "/check-runs"
	assocPath := "/repos/owner/repo/commits/" + externalCheckTestHead + "/pulls"
	openPath := "/repos/owner/repo/pulls"
	individualPath := "/repos/owner/repo/check-runs/41"
	var body string
	switch p {
	case "/repos/owner/repo":
		body = `{"id":9,"full_name":"owner/repo"}`
	case batchPath:
		require.False(t, changed)
		body = `{"check_runs":[` + entry(41, "in_progress") + "," + entry(42, "in_progress") + "]}"
	case assocPath:
		if changed {
			body = closed
		} else if variant == "associated-page" {
			body = open
			mutate()
		} else {
			body = "[]"
		}
	case openPath:
		if changed {
			body = "[]"
		} else {
			require.Equal(t, "common-open-page", variant)
			body = open
			mutate()
		}
	case individualPath:
		require.True(t, changed, "fresh new-revision read must follow the earlier cached page")
		body = entry(41, "queued")
	default:
		t.Fatalf("unexpected request %s", p)
	}
	return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
}
