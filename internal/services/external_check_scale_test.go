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
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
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
	repoOf := func(id int64) int64 {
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
				body = base + fmt.Sprintf(`,"status":"completed","conclusion":"success","completed_at":"%s"}`, old.Add(time.Minute).Format(time.RFC3339Nano))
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
			var entries []string
			for id := int64(1); id <= 42; id++ {
				if repoOf(id) == repoID && id%3 != 0 && id%7 != 0 {
					entries = append(entries, fmt.Sprintf(`{"number":%d,"state":"open","base":{"repo":{"id":%d}},"head":{"sha":"%040x"}}`, id, repoID, id))
				}
			}
			body = "[" + strings.Join(entries, ",") + "]"
		default:
			t.Fatalf("unexpected request %s", req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Header: coreHeaders(5000, 4500-int64(dispatched), reset), Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	total := 0
	bestFresh, bestCurrentFresh := 0, 0
	firstCompleteSweep := 0
	for sweep := 1; sweep <= 4; sweep++ {
		logical = now.Add(time.Duration(sweep-1) * 15 * time.Minute)
		before := dispatched
		repos = map[int64]int{}
		r.sweepExternalChecks(ctx)
		require.LessOrEqual(t, dispatched-before, externalCheckMaxDispatch)
		for _, count := range repos {
			require.Equal(t, 1, count, "repository lookup cache must be per sweep")
		}
		if sweep == 1 {
			require.GreaterOrEqual(t, len(repos), 4, "priority spreads across repositories before repeats")
		}
		total = 0
		fresh, currentFresh := 0, 0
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
	require.Positive(t, paces)
	t.Logf("42 distinct HEAD, 12 repositories; total dispatches=%d paced=%d", dispatched, paces)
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

func TestExternalScaleBatchPositiveAndMissingFallback(t *testing.T) {
	logger.InitLogger("error")
	for _, mode := range []string{"positive", "missing", "duplicate", "wrong-app", "bad-status"} {
		t.Run(mode, func(t *testing.T) {
			r, err := NewRunReconciler(nil, "github.com", "mock-only", time.Minute, time.Hour, nil)
			require.NoError(t, err)
			store := &externalCheckTestStore{candidates: externalCheckCandidateFixtures(2)}
			require.NoError(t, r.EnableExternalCheckVerification(store))
			calls := map[string]int{}
			entry := func(id int64, app int64, status string) string {
				return fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":%d},"head_sha":"%s","status":"%s"}`, id, id, app, externalCheckTestHead, status)
			}
			r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				p := req.URL.Path
				calls[p]++
				var body string
				switch {
				case p == "/repos/owner/repo":
					body = `{"id":9,"full_name":"owner/repo"}`
				case strings.HasSuffix(p, "/check-runs"):
					require.Equal(t, "all", req.URL.Query().Get("filter"))
					first, second := entry(41, 12, "in_progress"), entry(42, 12, "in_progress")
					switch mode {
					case "missing":
						second = ""
					case "duplicate":
						second = second + "," + second
					case "wrong-app":
						second = entry(42, 999, "in_progress")
					case "bad-status":
						second = entry(42, 12, "invented")
					}
					if second != "" {
						first += "," + second
					}
					body = `{"check_runs":[` + first + `]}`
				case p == "/repos/owner/repo/check-runs/42":
					body = entry(42, 12, "in_progress")
				case strings.HasSuffix(p, "/pulls"):
					body = fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, externalCheckTestHead)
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
				body = base + fmt.Sprintf(`,"status":"completed","conclusion":"success","completed_at":"%s"}`, old.Add(time.Minute).Format(time.RFC3339Nano))
			} else {
				body = base + `,"status":"in_progress"}`
			}
		case strings.HasSuffix(req.URL.Path, "/pulls") && strings.Contains(req.URL.Path, "/commits/"):
			sha := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/commits/"), "/pulls")
			body = fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, sha)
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
	require.LessOrEqual(t, len(checked), 3, "at most one terminal recheck from spare capacity")
	for _, id := range []int64{13, 14} {
		v, err := db.GetExternalCheckVerification(ctx, 9, id)
		require.NoError(t, err)
		require.Equal(t, "current_open_head", v.PRScope)
	}
	require.Nil(t, r.external.historyDeferred)
}

func TestExternalScaleExpandedLostHeadersAndReserveStopActualDispatch(t *testing.T) {
	logger.InitLogger("error")
	for _, mode := range []string{"missing", "low"} {
		t.Run(mode, func(t *testing.T) {
			r, err := NewRunReconciler(nil, "github.com", "mock", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			require.NoError(t, r.EnableExternalCheckVerification(&externalCheckTestStore{}))
			now := time.Now().UTC()
			reset := now.Add(time.Hour)
			r.observeExternalCoreRate(coreHeaders(5000, 4500, reset), now)
			r.externalDispatchWait = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }
			dispatch := 0
			wire := &externalSweepTransport{r: r, cap: 40, next: externalCheckMockTransport(func(_ *http.Request) (*http.Response, error) {
				dispatch++
				h := make(http.Header)
				if mode == "low" {
					h = coreHeaders(5000, 1000, reset)
				}
				return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			})}
			client := *r.client
			client.Transport = wire
			want := 10
			if mode == "low" {
				want = 1
			}
			for i := 0; i < want; i++ {
				_, err := r.fetchReconciliationWithClient(context.Background(), &client, r.apiBase+"/repos/owner/repo")
				require.NoError(t, err)
			}
			_, err = r.fetchReconciliationWithClient(context.Background(), &client, r.apiBase+"/repos/owner/repo")
			require.ErrorIs(t, err, errExternalCheckRateReserve)
			require.Equal(t, want, dispatch)
		})
	}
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
	require.Empty(t, store.verified)
}
