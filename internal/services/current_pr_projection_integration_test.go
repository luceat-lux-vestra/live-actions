package services

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/currentpr"
	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
)

func testProjectionDB(t *testing.T) (*database.DBWrapper, func(string) int) {
	t.Helper()
	logger.InitLogger("error")
	w, r, e := database.InitDB(filepath.Join(t.TempDir(), "projection.db"))
	require.NoError(t, e)
	db := database.NewDBWrapper(w, r).(*database.DBWrapper)
	t.Cleanup(func() { db.StopExternalQueries(); _ = r.Close(); _ = w.Close() })
	return db, func(table string) int {
		var n int
		require.NoError(t, r.QueryRow("SELECT COUNT(*) FROM "+table).Scan(&n))
		return n
	}
}
func runtimeRepo(n int) map[string]any {
	return map[string]any{"id": fmt.Sprintf("R_demo_%d", n), "fullDatabaseId": fmt.Sprintf("%d", 4_000_000_000+n), "nameWithOwner": fmt.Sprintf("owner/repo-%d", n)}
}
func runtimeCommit(n int, head string) map[string]any {
	return map[string]any{"oid": head, "repository": runtimeRepo(n)}
}
func runtimePage(nodes []any) map[string]any {
	return map[string]any{"totalCount": len(nodes), "pageInfo": map[string]any{"hasNextPage": false, "endCursor": "terminal"}, "nodes": nodes}
}
func syntheticGraphQLResponse(t *testing.T, req *http.Request, heads map[int][]int, now time.Time, remaining int) []byte {
	t.Helper()
	require.Equal(t, http.MethodPost, req.Method)
	require.Equal(t, "https://api.github.com/graphql", req.URL.String())
	require.Equal(t, "Bearer mock-only", req.Header.Get("Authorization"))
	var input struct {
		Query     string
		Variables map[string]any
	}
	require.NoError(t, json.NewDecoder(req.Body).Decode(&input))
	require.True(t, strings.HasPrefix(input.Query, "query CurrentPRInventory("))
	require.NotContains(t, input.Query, "mutation")
	data := map[string]any{}
	aliases := 0
	for i := 0; i < 5; i++ {
		suffix := strconv.Itoa(i)
		name, ok := input.Variables["name"+suffix]
		if !ok {
			break
		}
		aliases++
		require.Equal(t, "owner", input.Variables["owner"+suffix])
		var n int
		_, err := fmt.Sscanf(name.(string), "repo-%d", &n)
		require.NoError(t, err)
		repo := runtimeRepo(n)
		if value, ok := input.Variables["sha"+suffix]; ok {
			sha := value.(string)
			commit := runtimeCommit(n, sha)
			check := map[string]any{"__typename": "CheckRun", "id": "node-" + sha, "name": "new external check", "status": "IN_PROGRESS", "repository": runtimeRepo(n), "checkSuite": map[string]any{"repository": runtimeRepo(n), "commit": commit, "app": map[string]any{"id": "A_demo", "databaseId": 24, "slug": "new-app", "name": "New app"}}}
			nodes := []any{check}
			statusCount := 0
			if sha == fmt.Sprintf("%040x", 10000) {
				nodes = append(nodes, map[string]any{"__typename": "StatusContext", "id": "status-" + sha, "context": "external context", "state": "PENDING", "commit": commit})
				statusCount = 1
			}
			contexts := runtimePage(nodes)
			contexts["checkRunCount"] = 1
			contexts["statusContextCount"] = statusCount
			repo["object"] = map[string]any{"__typename": "Commit", "oid": sha, "repository": runtimeRepo(n), "statusCheckRollup": map[string]any{"commit": commit, "contexts": contexts}}
		} else {
			rows := []any{}
			for _, h := range heads[n] {
				rows = append(rows, map[string]any{"number": h, "state": "OPEN", "headRefOid": fmt.Sprintf("%040x", h), "baseRepository": runtimeRepo(n), "headRepository": runtimeRepo(n)})
			}
			repo["pullRequests"] = runtimePage(rows)
		}
		data["a"+suffix] = repo
	}
	require.Positive(t, aliases)
	require.LessOrEqual(t, aliases, 5)
	data["rateLimit"] = map[string]any{"cost": 1, "limit": 5000, "remaining": remaining, "resetAt": now.Add(time.Hour)}
	b, err := json.Marshal(map[string]any{"data": data})
	require.NoError(t, err)
	return b
}
func TestCurrentPRIntegratedSharedTransportAndHistoricalParity(t *testing.T) {
	db, count := testProjectionDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	logical := now
	cutoff := now.Add(-24 * time.Hour)
	repoID := func(n int) int64 { return 4_000_000_000 + int64(n) }
	for id := 1; id <= 290; id++ {
		group := (id-1)%278 + 1
		n := (group-1)%19 + 1
		eventTime := now.Add(-time.Hour)
		if id > 93 {
			eventTime = now.Add(-48 * time.Hour)
		}
		event := models.CheckRunEvent{Action: "created", Repository: models.CheckRepository{ID: repoID(n), FullName: fmt.Sprintf("owner/repo-%d", n)}, CheckRun: models.CheckRun{ID: int64(id), Name: "history", HeadSHA: fmt.Sprintf("%040x", group), Status: "in_progress", StartedAt: &eventTime, App: &models.CheckApp{ID: 4, Slug: "arbitrary", Name: "Old app"}}}
		_, err := db.StoreCheckRunObservation(ctx, event, fmt.Sprintf("history-%d", id), eventTime)
		require.NoError(t, err)
	}
	raw, err := db.SummarizeExternalChecks(ctx, 0, 0, true, cutoff)
	require.NoError(t, err)
	require.Equal(t, int64(93), raw.Running)
	require.Equal(t, int64(197), raw.Stale)
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	refreshed := 0
	require.NoError(t, r.EnableExternalCheckVerification(db, func() { refreshed++ }))
	r.externalClock = func() time.Time { return logical }
	p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
	require.NoError(t, err)
	require.NoError(t, r.EnableCurrentPRProjection(p))
	reset := now.Add(time.Hour)
	r.observeExternalCoreRate(coreHeaders(5000, 4500, reset), now)
	waits := 0
	r.externalDispatchWait = func(_ context.Context, d time.Duration) error {
		require.LessOrEqual(t, d, time.Second)
		logical = logical.Add(d)
		waits++
		return nil
	}
	graph, rest := 0, 0
	heads := map[int][]int{1: {96, 115, 134}, 2: {97, 10000}}
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodPost {
			graph++
			b := syntheticGraphQLResponse(t, req, heads, now, 4900-graph)
			// Exercise empty provider display names across the real projection
			// boundary without relaxing its identity or lifecycle evidence.
			b = []byte(strings.ReplaceAll(string(b), `"name":"new external check"`, `"name":""`))
			h := http.Header{"X-Ratelimit-Resource": {"graphql"}}
			return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(string(b)))}, nil
		}
		require.Equal(t, http.MethodGet, req.Method)
		rest++
		// Deliberately benign denied retained history lookups. Existing history
		// proof/negative-evidence contract remains unchanged, not a terminal repair.
		return &http.Response{StatusCode: 403, Header: coreHeaders(5000, int64(4500-rest), reset), Body: io.NopCloser(strings.NewReader(`{"message":"fixture denied"}`))}, nil
	})
	r.sweepExternalChecks(ctx)
	overview, err := p.Summary(ctx, 0, 0, true)
	require.NoError(t, err)
	require.True(t, overview.Enabled)
	require.True(t, overview.Checks.Complete)
	require.True(t, overview.Statuses.Complete)
	require.Equal(t, 5, overview.Checks.Running)
	require.Equal(t, 1, overview.Statuses.Pending)
	require.Len(t, overview.Active, 5)
	for _, preview := range overview.Active {
		require.Equal(t, "Check name unavailable", preview.Name)
		require.Equal(t, "node-"+preview.HeadSHA, preview.NodeID)
		require.Equal(t, int64(24), preview.AppID)
	}
	require.Equal(t, 7, graph)
	require.Positive(t, rest)
	require.LessOrEqual(t, rest+graph, 40)
	require.Equal(t, int64(4500-rest), r.externalCoreRate.remaining)
	require.True(t, r.externalCoreRate.trusted)
	require.Equal(t, rest+graph-1, waits)
	require.Positive(t, refreshed)
	beforeDispatch := graph + rest
	scoped, err := p.Summary(ctx, repoID(2), 24, true)
	require.NoError(t, err)
	require.True(t, scoped.Checks.Complete)
	require.Equal(t, 2, scoped.Checks.Running)
	require.Equal(t, 1, scoped.Statuses.Pending)
	require.Len(t, scoped.Active, 2)
	require.Equal(t, beforeDispatch, graph+rest, "API reads only immutable local view")
	post, err := db.SummarizeExternalChecks(ctx, 0, 0, true, cutoff)
	require.NoError(t, err)
	require.Equal(t, raw, post)
	for table, want := range map[string]int{"check_run_observations": 290, "external_check_verifications": 0, "workflow_runs": 0, "webhook_admission_receipts": 0, "commit_status_observations": 0} {
		require.Equal(t, want, count(table), table)
	}
	t.Logf("integrated actual fake-wire GraphQL=%d legacy REST=%d (total=%d), raw93/197 unchanged, API current5/status1, REST core debited only actual GETs", graph, rest, graph+rest)
	// A new admitted revision invalidates the affected published generation
	// immediately at API read, without waking the provider.
	late := models.CheckRunEvent{Action: "created", Repository: models.CheckRepository{ID: repoID(2), FullName: "owner/repo-2"}, CheckRun: models.CheckRun{ID: 500, Name: "late observation", HeadSHA: fmt.Sprintf("%040x", 20000), Status: "in_progress", StartedAt: &logical, App: &models.CheckApp{ID: 4, Slug: "arbitrary"}}}
	_, err = db.StoreCheckRunObservation(ctx, late, "late", logical)
	require.NoError(t, err)
	stale, err := p.Summary(ctx, repoID(2), 0, true)
	require.NoError(t, err)
	require.False(t, stale.Checks.Complete)
	require.Zero(t, stale.Checks.Running)
	unaffected, err := p.Summary(ctx, repoID(1), 0, true)
	require.NoError(t, err)
	require.True(t, unaffected.Checks.Complete)
	require.Equal(t, 3, unaffected.Checks.Running)
	require.Equal(t, beforeDispatch, graph+rest)

}

func TestCurrentPRIntegratedZeroLegacyAndSharedRateStop(t *testing.T) {
	for _, name := range []string{"empty", "http200-rate", "http429", "redirect"} {
		t.Run(name, func(t *testing.T) {
			db, _ := testProjectionDB(t)
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Second)
			logical := now
			// Status-only repository inventory has zero legacy check observation IDs.
			e := models.CommitStatusEvent{ID: 1, Repository: models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}, SHA: fmt.Sprintf("%040x", 1), Context: "observed", State: "pending", CreatedAt: now}
			_, err := db.StoreCommitStatusObservation(ctx, e, "status", now)
			require.NoError(t, err)
			r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			r.externalClock = func() time.Time { return logical }
			require.NoError(t, r.EnableExternalCheckVerification(db))
			p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
			require.NoError(t, err)
			require.NoError(t, r.EnableCurrentPRProjection(p))
			r.observeExternalCoreRate(coreHeaders(5000, 4500, now.Add(time.Hour)), now)
			calls := 0
			r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, "https://api.github.com/graphql", req.URL.String())
				h := http.Header{"X-Ratelimit-Resource": {"graphql"}}
				switch name {
				case "http200-rate":
					return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(`{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`))}, nil
				case "http429":
					h.Set("Retry-After", "1200")
					return &http.Response{StatusCode: 429, Header: h, Body: io.NopCloser(strings.NewReader("{}"))}, nil
				case "redirect":
					h.Set("Location", "https://api.github.com/unexpected")
					return &http.Response{StatusCode: 302, Header: h, Body: io.NopCloser(strings.NewReader("{}"))}, nil
				default:
					return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(string(syntheticGraphQLResponse(t, req, nil, now, 4900))))}, nil
				}
			})
			r.sweepExternalChecks(ctx)
			require.Equal(t, 1, calls)
			require.Equal(t, int64(4500), r.externalCoreRate.remaining, "GraphQL must not charge REST core")
			overview, err := p.Summary(ctx, 0, 0, true)
			require.NoError(t, err)
			if name == "empty" {
				// A real admitted repo with no open HEADs is qualified
				// coverage, not an unresolved or omitted repository.
				want := currentpr.Coverage{Repositories: 1, FreshRepositories: 1, Complete: true, Oldest: &now}
				require.Equal(t, want, overview.Checks)
				require.Equal(t, want, overview.Statuses)
				require.Empty(t, overview.Active)
				require.Empty(t, overview.PendingStatuses)
			} else {
				require.False(t, overview.Checks.Complete)
			}
			if name == "http200-rate" || name == "http429" {
				require.True(t, r.retryAt.After(now))
				r.sweepExternalChecks(ctx)
				require.Equal(t, 1, calls, "shared backoff prevents any second dispatch")
			}
			require.Zero(t, overview.Checks.Running)
		})
	}
}

// Explicit provider retry guidance is shared with the historical lane even
// when the current lookup failed with a non-rate-specific HTTP status.
func TestCurrentPRIntegratedExplicitRetryAfterStopsBothLanes(t *testing.T) {
	for _, name := range []string{"retry-after", "ordinary-refusal"} {
		t.Run(name, func(t *testing.T) {
			db, _ := testProjectionDB(t)
			ctx := context.Background()
			// Deliberately diverge the injected shared-clock receipt from wall
			// time so every Retry-After gate must use one consistent anchor.
			now := time.Now().UTC().Truncate(time.Second).Add(3 * time.Hour)
			logical := now
			event := externalCheckStateFixture().Observation.Event
			event.Repository = models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}
			event.CheckRun.ID = 1
			event.CheckRun.Name = "history"
			event.CheckRun.HeadSHA = fmt.Sprintf("%040x", 1)
			started := now.Add(-2 * time.Hour)
			event.CheckRun.StartedAt = &started
			_, err := db.StoreCheckRunObservation(ctx, event, "historical", started)
			require.NoError(t, err)
			r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			r.externalClock = func() time.Time { return logical }
			r.externalDispatchWait = func(_ context.Context, d time.Duration) error { logical = logical.Add(d); return nil }
			require.NoError(t, r.EnableExternalCheckVerification(db))
			p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
			require.NoError(t, err)
			require.NoError(t, r.EnableCurrentPRProjection(p))
			r.observeExternalCoreRate(coreHeaders(5000, 4500, now.Add(time.Hour)), now)
			graph, rest := 0, 0
			r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodPost {
					graph++
					require.Equal(t, "https://api.github.com/graphql", req.URL.String())
					h := http.Header{"X-Ratelimit-Resource": {"graphql"}}
					if name == "retry-after" {
						h.Set("Retry-After", "1200")
					}
					return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: h, Body: io.NopCloser(strings.NewReader("{}"))}, nil
				}
				require.Equal(t, http.MethodGet, req.Method)
				rest++
				return &http.Response{StatusCode: 403, Header: coreHeaders(5000, int64(4500-rest), now.Add(time.Hour)), Body: io.NopCloser(strings.NewReader(`{"message":"fixture denied"}`))}, nil
			})
			r.sweepExternalChecks(ctx)
			require.Equal(t, 1, graph)
			overview, err := p.Summary(ctx, 0, 0, true)
			require.NoError(t, err)
			require.False(t, overview.Checks.Complete)
			if name == "retry-after" {
				require.Zero(t, rest, "explicit Retry-After blocks legacy dispatch in the same sweep")
				require.False(t, r.retryAt.Before(now.Add(20*time.Minute)))
				logical = now.Add(15 * time.Minute)
				r.sweepExternalChecks(ctx)
				require.Equal(t, 1, graph, "next 15-minute sweep is still inside the explicit backoff")
				require.Zero(t, rest)
				require.Equal(t, int64(4500), r.externalCoreRate.remaining)
			} else {
				require.Positive(t, rest, "ordinary non-rate refusal leaves historical allowance available")
				require.False(t, r.retryAt.After(logical))
			}
		})
	}
}

func TestCurrentPRIntegratedTinyQuotaAlternatesWholeTurns(t *testing.T) {
	db, count := testProjectionDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	logical := now
	event := externalCheckStateFixture().Observation.Event
	event.Repository = models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}
	event.CheckRun.ID = 1
	event.CheckRun.Name = "history"
	event.CheckRun.HeadSHA = fmt.Sprintf("%040x", 1)
	started := now.Add(-2 * time.Hour)
	event.CheckRun.StartedAt = &started
	_, err := db.StoreCheckRunObservation(ctx, event, "historical", started)
	require.NoError(t, err)
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	r.externalClock = func() time.Time { return logical }
	r.externalDispatchWait = func(_ context.Context, d time.Duration) error { return nil }
	require.NoError(t, r.EnableExternalCheckVerification(db))
	p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
	require.NoError(t, err)
	require.NoError(t, r.EnableCurrentPRProjection(p))
	r.observeExternalCoreRate(coreHeaders(5000, 1002, logical.Add(15*time.Minute)), logical)
	graph, rest := 0, 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodPost {
			graph++
			return &http.Response{StatusCode: 200, Header: http.Header{"X-Ratelimit-Resource": {"graphql"}}, Body: io.NopCloser(strings.NewReader(string(syntheticGraphQLResponse(t, req, map[int][]int{1: {10000}}, now, 4900-graph))))}, nil
		}
		rest++
		var response any
		switch req.URL.Path {
		case "/repos/owner/repo-1":
			response = map[string]any{"id": event.Repository.ID, "full_name": event.Repository.FullName}
		case "/repos/owner/repo-1/check-runs/1":
			response = map[string]any{"id": 1, "head_sha": event.CheckRun.HeadSHA, "status": "completed", "conclusion": "success", "started_at": started, "completed_at": now, "app": event.CheckRun.App, "url": "https://api.github.com/repos/owner/repo-1/check-runs/1"}
		default:
			t.Fatal("unexpected history lookup", req.URL.Path)
		}
		b, e := json.Marshal(response)
		require.NoError(t, e)
		return &http.Response{StatusCode: 200, Header: coreHeaders(5000, int64(1002-rest), logical.Add(15*time.Minute)), Body: io.NopCloser(strings.NewReader(string(b)))}, nil
	})
	r.sweepExternalChecks(ctx)
	require.Equal(t, 2, graph)
	require.Zero(t, rest)
	overview, err := p.Summary(ctx, 0, 0, true)
	require.NoError(t, err)
	require.True(t, overview.Checks.Complete)
	require.Equal(t, 1, overview.Checks.Running)
	logical = now.Add(15 * time.Minute)
	r.observeExternalCoreRate(coreHeaders(5000, 1002, logical.Add(15*time.Minute)), logical)
	r.sweepExternalChecks(ctx)
	require.Equal(t, 2, graph)
	require.Equal(t, 2, rest)
	require.Equal(t, 1, count("external_check_verifications"))
	require.Equal(t, 1, count("check_run_observations"))
	t.Log("tiny 2-dispatch cap: current whole turn then history whole turn; retained verification stays independent")
}

func TestCurrentPRIntegratedNativeAdmittedOwnershipProof(t *testing.T) {
	db, _ := testProjectionDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	makeEvent := func(repo int, check int64, owner string) models.CheckRunEvent {
		app := &models.CheckApp{ID: 99, Slug: "github-actions", Name: "Native"}
		app.Owner = &struct {
			Login string `json:"login"`
		}{Login: owner}
		return models.CheckRunEvent{Action: "created", Repository: models.CheckRepository{ID: int64(4_000_000_000 + repo), FullName: fmt.Sprintf("owner/repo-%d", repo)}, CheckRun: models.CheckRun{ID: check, Name: "observed native", HeadSHA: fmt.Sprintf("%040x", check), Status: "queued", App: app}}
	}
	_, err := db.StoreCheckRunObservation(ctx, makeEvent(1, 1, "github"), "first", now)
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
	calls := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet {
			return &http.Response{StatusCode: 403, Header: coreHeaders(5000, 4499, now.Add(time.Hour)), Body: io.NopCloser(strings.NewReader("{}"))}, nil
		}
		calls++
		b := syntheticGraphQLResponse(t, req, map[int][]int{1: {10000}}, now, 4900-calls)
		var body map[string]any
		require.NoError(t, json.Unmarshal(b, &body))
		for alias, raw := range body["data"].(map[string]any) {
			if alias == "rateLimit" {
				continue
			}
			repo := raw.(map[string]any)
			if object, ok := repo["object"].(map[string]any); ok {
				nodes := object["statusCheckRollup"].(map[string]any)["contexts"].(map[string]any)["nodes"].([]any)
				for _, rawNode := range nodes {
					node := rawNode.(map[string]any)
					if node["__typename"] == "CheckRun" {
						node["checkSuite"].(map[string]any)["app"] = map[string]any{"id": "A_verified", "databaseId": 99, "slug": "github-actions", "name": "Native"}
					}
				}
			}
		}
		b, err = json.Marshal(body)
		require.NoError(t, err)
		return &http.Response{StatusCode: 200, Header: http.Header{"X-Ratelimit-Resource": {"graphql"}}, Body: io.NopCloser(strings.NewReader(string(b)))}, nil
	})
	r.sweepExternalChecks(ctx)
	overview, err := p.Summary(ctx, 4_000_000_001, 0, true)
	require.NoError(t, err)
	require.True(t, overview.AppOwnershipCurrent)
	require.True(t, overview.Checks.Complete)
	require.Zero(t, overview.Checks.Running)
	require.True(t, overview.Statuses.Complete)
	include, err := p.Summary(ctx, 4_000_000_001, 0, false)
	require.NoError(t, err)
	require.True(t, include.Checks.Complete)
	require.Equal(t, 1, include.Checks.Running)
	before := calls
	// Conflicting admitted owner in a separate repository invalidates the
	// ownership proof, even though this selected repo's revision is unchanged.
	_, err = db.StoreCheckRunObservation(ctx, makeEvent(2, 2, "other"), "owner-conflict", now)
	require.NoError(t, err)
	overview, err = p.Summary(ctx, 4_000_000_001, 0, true)
	require.NoError(t, err)
	require.False(t, overview.AppOwnershipCurrent)
	require.False(t, overview.Checks.Complete)
	require.Zero(t, overview.Checks.Running)
	require.True(t, overview.Statuses.Complete)
	require.Equal(t, 1, overview.Statuses.Pending)
	require.Equal(t, before, calls)
	// First ownership-reacquisition request fails after an actual mock
	// dispatch. Independently qualified status evidence for unchanged repo1
	// must retain the original age even after the worker resets checks.
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodPost {
			calls++
		}
		return &http.Response{StatusCode: 503, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})
	r.sweepExternalChecks(ctx)
	require.Equal(t, before+1, calls)
	overview, err = p.Summary(ctx, 4_000_000_001, 0, true)
	require.NoError(t, err)
	require.False(t, overview.Checks.Complete)
	require.Zero(t, overview.Checks.Running)
	require.True(t, overview.Statuses.Complete, "failed ownership refresh must not drop independent status evidence")
	require.Equal(t, 1, overview.Statuses.Pending)
	require.NotNil(t, overview.Statuses.Oldest)
	require.True(t, overview.Statuses.Oldest.Equal(now), "ownership reset must not change the original sample age")
	// A new admitted status revision invalidates that one local sample.
	status := models.CommitStatusEvent{ID: 999, Repository: models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}, SHA: fmt.Sprintf("%040x", 10000), Context: "external context", State: "success", CreatedAt: now}
	_, err = db.StoreCommitStatusObservation(ctx, status, "new-status", now)
	require.NoError(t, err)
	overview, err = p.Summary(ctx, 4_000_000_001, 0, true)
	require.NoError(t, err)
	require.False(t, overview.Statuses.Complete)
	require.Zero(t, overview.Statuses.Pending)
}

func TestCurrentPRRepositoryChoicesIncludeReviewOnlyAndRetainExactID(t *testing.T) {
	db, _ := testProjectionDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	const reviewOnly = int64(9007199254740993)
	const statusOnly = int64(4_000_000_001)
	_, err := db.StoreReviewActivity(ctx, models.ReviewActivity{
		Repository: models.CheckRepository{ID: reviewOnly, FullName: "owner/review-only"},
		PR:         1, Provider: "Unclassified", Actor: "owner", Kind: "requested", EventType: "issue_comment", SourceID: 1, OccurredAt: now, ReceivedAt: now,
	}, "review-only")
	require.NoError(t, err)
	_, err = db.StoreCommitStatusObservation(ctx, models.CommitStatusEvent{ID: 2, Repository: models.CheckRepository{ID: statusOnly, FullName: "owner/status-only"}, SHA: fmt.Sprintf("%040x", 1), Context: "status", State: "pending", CreatedAt: now}, "status-only", now)
	require.NoError(t, err)
	old, err := db.GetCheckRunOptions(ctx)
	require.NoError(t, err)
	require.Len(t, old.Repositories, 1, "legacy options omit review-only identity")
	p, err := NewCurrentPRProjection(db, []string{"owner/unknown-name-only"}, func() time.Time { return now }, 30*time.Minute, 24*time.Hour)
	require.NoError(t, err)
	for _, selected := range []int64{0, reviewOnly} {
		current, err := p.Summary(ctx, selected, 0, true)
		require.NoError(t, err)
		require.Equal(t, []currentpr.RepositoryOption{{ID: statusOnly, Label: "owner/status-only"}, {ID: reviewOnly, Label: "owner/review-only"}}, current.RepositoryOptions)
		require.False(t, current.Checks.Complete)
		require.Empty(t, current.Active)
	}
}

func TestCurrentPRIntegratedHTTP200GraphQLExhaustionHonorsReset(t *testing.T) {
	db, _ := testProjectionDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	logical := now
	e := models.CheckRunEvent{Action: "created", Repository: models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}, CheckRun: models.CheckRun{ID: 22, Name: "history", HeadSHA: fmt.Sprintf("%040x", 22), Status: "queued", App: &models.CheckApp{ID: 4, Slug: "fixture"}}}
	_, err := db.StoreCheckRunObservation(ctx, e, "history", now.Add(-time.Hour))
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
	reset := now.Add(45 * time.Minute)
	graph, rest := 0, 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet {
			rest++
			return &http.Response{StatusCode: 403, Header: coreHeaders(5000, 4499, now.Add(time.Hour)), Body: io.NopCloser(strings.NewReader("{}"))}, nil
		}
		graph++
		h := http.Header{}
		h.Set("X-RateLimit-Resource", "graphql")
		h.Set("X-RateLimit-Remaining", "0")
		h.Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(`{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`))}, nil
	})
	r.sweepExternalChecks(ctx)
	require.Equal(t, 1, graph)
	require.Zero(t, rest)
	require.True(t, reset.Equal(r.retryAt), "validated GraphQL exhaustion must retain reset provenance: got %s, expected %s", r.retryAt, reset)
	require.Equal(t, int64(4500), r.externalCoreRate.remaining)
	for _, minute := range []int{15, 30, 44} {
		logical = now.Add(time.Duration(minute) * time.Minute)
		r.sweepExternalChecks(ctx)
		require.Equal(t, 1, graph)
		require.Zero(t, rest)
	}
	logical = reset
	r.sweepExternalChecks(ctx)
	require.Equal(t, 2, graph)
	require.Zero(t, rest)
}

func TestCurrentPRIntegratedRESTReserveDoesNotBlockGraphQL(t *testing.T) {
	for _, remaining := range []int64{1000, 1001} {
		t.Run(fmt.Sprint(remaining), func(t *testing.T) {
			db, _ := testProjectionDB(t)
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Second)
			logical := now
			e := models.CheckRunEvent{Action: "created", Repository: models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}, CheckRun: models.CheckRun{ID: 22, Name: "retained", HeadSHA: fmt.Sprintf("%040x", 22), Status: "queued", App: &models.CheckApp{ID: 4, Slug: "fixture"}}}
			_, err := db.StoreCheckRunObservation(ctx, e, "history", now.Add(-time.Hour))
			require.NoError(t, err)
			r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			r.externalClock = func() time.Time { return logical }
			r.externalDispatchWait = func(context.Context, time.Duration) error { return nil }
			require.NoError(t, r.EnableExternalCheckVerification(db))
			p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
			require.NoError(t, err)
			require.NoError(t, r.EnableCurrentPRProjection(p))
			r.observeExternalCoreRate(coreHeaders(5000, remaining, now.Add(time.Hour)), now)
			graph, rest := 0, 0
			r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodGet {
					rest++
					return &http.Response{StatusCode: 403, Header: coreHeaders(5000, 4499, now.Add(2*time.Hour)), Body: io.NopCloser(strings.NewReader("{}"))}, nil
				}
				graph++
				return &http.Response{StatusCode: 200, Header: http.Header{"X-Ratelimit-Resource": {"graphql"}}, Body: io.NopCloser(strings.NewReader(string(syntheticGraphQLResponse(t, req, map[int][]int{1: {10000}}, logical, 4900-graph))))}, nil
			})
			r.sweepExternalChecks(ctx)
			require.Equal(t, 2, graph, "REST reserve must not stop bounded current inventory and HEAD lookup")
			require.Zero(t, rest, "REST reserve remains enforced")
			require.Equal(t, remaining, r.externalCoreRate.remaining)
			overview, err := p.Summary(ctx, 0, 0, true)
			require.NoError(t, err)
			require.True(t, overview.Checks.Complete)
			require.Equal(t, 1, overview.Checks.Running)
			require.True(t, overview.Statuses.Complete)
			require.Equal(t, 1, overview.Statuses.Pending)
			// Restore usable core capacity in a new reset window; historical
			// work was not discarded by the GraphQL-only turn.
			logical = now.Add(time.Minute)
			r.observeExternalCoreRate(coreHeaders(5000, 4500, now.Add(2*time.Hour)), logical)
			r.sweepExternalChecks(ctx)
			require.Positive(t, rest)
		})
	}
}

func TestCurrentPRGraphQLBodyBackoffHeaderQualification(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, resource, remaining string
		reset                     time.Time
		duplicate                 bool
		want                      time.Duration
	}{
		{"valid exhausted", "graphql", "0", now.Add(45 * time.Minute), false, 45 * time.Minute},
		{"missing category", "", "0", now.Add(45 * time.Minute), false, 15 * time.Minute},
		{"wrong category", "core", "0", now.Add(45 * time.Minute), false, 15 * time.Minute},
		{"duplicate category", "graphql", "0", now.Add(45 * time.Minute), true, 15 * time.Minute},
		{"not exhausted", "graphql", "5", now.Add(45 * time.Minute), false, 15 * time.Minute},
		{"past reset", "graphql", "0", now.Add(-time.Minute), false, 15 * time.Minute},
		{"implausible reset", "graphql", "0", now.Add(3 * time.Hour), false, 15 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &RunReconciler{interval: 15 * time.Minute, externalClock: func() time.Time { return now }}
			h := http.Header{}
			if tc.resource != "" {
				h.Set("X-RateLimit-Resource", tc.resource)
			}
			if tc.duplicate {
				h.Add("X-RateLimit-Resource", tc.resource)
			}
			h.Set("X-RateLimit-Remaining", tc.remaining)
			h.Set("X-RateLimit-Reset", strconv.FormatInt(tc.reset.Unix(), 10))
			body := `{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`
			page, err := r.readCurrentGraphQLResponse(&http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}, currentpr.BatchPage{ActualDispatches: 1})
			require.NoError(t, err)
			require.Equal(t, body, string(page.Body))
			require.Equal(t, tc.want, r.retryAt.Sub(now))
		})
	}
}

func TestCurrentPRIntegratedProactiveScopeContradictionPublishesUnknownBeforeNewHead(t *testing.T) {
	db, count := testProjectionDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	logical := now
	e := models.CommitStatusEvent{ID: 1, Repository: models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}, SHA: fmt.Sprintf("%040x", 10000), Context: "admitted", State: "pending", CreatedAt: now}
	_, err := db.StoreCommitStatusObservation(ctx, e, "fixture", now)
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
	graph, head, remaining := 0, 10000, 4900
	rateOrigin := now
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, http.MethodPost, req.Method, "status-only inventory has no retained check lookup")
		graph++
		body := syntheticGraphQLResponse(t, req, map[int][]int{1: {head}}, rateOrigin, remaining)
		return &http.Response{StatusCode: 200, Header: http.Header{"X-Ratelimit-Resource": {"graphql"}}, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
	})
	r.sweepExternalChecks(ctx)
	require.Equal(t, 2, graph)
	before, err := p.Summary(ctx, 0, 0, true)
	require.NoError(t, err)
	require.True(t, before.Checks.Complete)
	require.Equal(t, 1, before.Checks.Running)
	require.True(t, before.Statuses.Complete)
	require.Equal(t, 1, before.Statuses.Pending)

	// Proactively refresh while old samples remain before original TTL.
	// A changed open HEAD is accepted, then exhausted GraphQL allowance
	// forbids the new HEAD rollup. API must publish unknown, not old data.
	logical = now.Add(15 * time.Minute)
	head, remaining = 10001, 1000
	r.sweepExternalChecks(ctx)
	require.Equal(t, 3, graph, "only the changed inventory page may be sampled")
	after, err := p.Summary(ctx, 0, 0, true)
	require.NoError(t, err)
	want := currentpr.Coverage{Repositories: 1, UnknownRepositories: 1}
	require.Equal(t, want, after.Checks)
	require.Equal(t, want, after.Statuses)
	require.Empty(t, after.Active)
	require.Empty(t, after.PendingStatuses)
	require.Equal(t, 3, graph, "local summary never initiates provider dispatch")

	// New provider quota window permits an independently fresh sample.
	logical = now.Add(time.Hour + time.Second)
	rateOrigin, remaining = logical, 4900
	r.sweepExternalChecks(ctx)
	require.Equal(t, 5, graph)
	recovered, err := p.Summary(ctx, 0, 0, true)
	require.NoError(t, err)
	require.True(t, recovered.Checks.Complete)
	require.True(t, recovered.Statuses.Complete)
	require.Equal(t, 1, recovered.Checks.Running)
	require.Zero(t, recovered.Statuses.Pending)
	require.Len(t, recovered.Active, 1)
	require.Equal(t, fmt.Sprintf("%040x", 10001), recovered.Active[0].HeadSHA)
	require.Equal(t, 1, count("commit_status_observations"))
	require.Zero(t, count("check_run_observations"))
	require.Zero(t, count("external_check_verifications"))
	require.Zero(t, count("workflow_runs"))
}

type wallBeforeHistoryList struct {
	externalCheckReconciliationStore
	cancel context.CancelCauseFunc
}

func (s *wallBeforeHistoryList) ListExternalCheckScheduledCandidates(ctx context.Context, now, before time.Time, afterID, upperID int64, limit int, public bool, policy database.ExternalCheckVerificationSchedule) ([]database.ExternalCheckVerificationCandidate, error) {
	if s.cancel != nil {
		cancel := s.cancel
		s.cancel = nil
		cancel(errExternalCheckSweepDeadline)
		return nil, ctx.Err()
	}
	return s.externalCheckReconciliationStore.ListExternalCheckScheduledCandidates(ctx, now, before, afterID, upperID, limit, public, policy)
}

// Inject the same cause as the real sweep deadline at an actual delegated
// GraphQL request, history list or history pacing rather than sleeping for
// 55 seconds. The next usable sweep must offer historical REST a whole turn,
// then return to current work.
func TestCurrentPRIntegratedWallStopReservesWholeHistoryNext(t *testing.T) {
	for _, tc := range []struct {
		name, phase  string
		cause        error
		historyFirst bool
	}{
		{"sweep wall", "current", errExternalCheckSweepDeadline, true},
		{"history pacing wall", "pacing", errExternalCheckSweepDeadline, true},
		{"history listing wall", "listing", errExternalCheckSweepDeadline, true},
		{"caller cancellation", "current", context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, count := testProjectionDB(t)
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Second)
			logical := now
			event := externalCheckStateFixture().Observation.Event
			event.Repository = models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}
			event.CheckRun.ID = 1
			event.CheckRun.Name = "history"
			event.CheckRun.HeadSHA = fmt.Sprintf("%040x", 1)
			started := now.Add(-2 * time.Hour)
			event.CheckRun.StartedAt = &started
			_, err := db.StoreCheckRunObservation(ctx, event, "historical", started)
			require.NoError(t, err)
			r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
			require.NoError(t, err)
			r.externalClock = func() time.Time { return logical }

			interrupted, cancel := context.WithCancelCause(ctx)
			defer cancel(nil)
			var historyStore externalCheckReconciliationStore = db
			if tc.phase == "listing" {
				historyStore = &wallBeforeHistoryList{externalCheckReconciliationStore: db, cancel: cancel}
			}
			require.NoError(t, r.EnableExternalCheckVerification(historyStore))
			p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
			require.NoError(t, err)
			require.NoError(t, r.EnableCurrentPRProjection(p))
			// Exactly ten usable physical/REST dispatches, four of which
			// ordinary current work reserves for history.
			r.observeExternalCoreRate(coreHeaders(5000, 1010, logical.Add(15*time.Minute)), logical)
			require.Equal(t, 10, r.externalDispatchAllowance(logical))
			graph, rest := 0, 0
			r.externalDispatchWait = func(waitCtx context.Context, d time.Duration) error {
				logical = logical.Add(d)
				if tc.phase == "pacing" && graph == 1 && rest == 0 && interrupted.Err() == nil {
					cancel(tc.cause)
					require.ErrorIs(t, context.Cause(waitCtx), tc.cause)
					return waitCtx.Err()
				}
				return nil
			}
			r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodPost {
					graph++
					if graph == 1 && tc.phase == "current" {
						cancel(tc.cause)
						require.True(t, errors.Is(context.Cause(req.Context()), tc.cause))
						return nil, req.Context().Err()
					}
					heads := map[int][]int{1: {10000}}
					if tc.phase != "current" && graph == 1 {
						// A complete empty inventory consumes exactly one
						// GraphQL request, then history reaches pacing.
						heads = nil
					}
					return &http.Response{StatusCode: 200, Header: http.Header{"X-Ratelimit-Resource": {"graphql"}}, Body: io.NopCloser(strings.NewReader(string(syntheticGraphQLResponse(t, req, heads, logical, 4900-graph))))}, nil
				}
				require.Equal(t, http.MethodGet, req.Method)
				rest++
				var response any
				switch req.URL.Path {
				case "/repos/owner/repo-1":
					response = map[string]any{"id": event.Repository.ID, "full_name": event.Repository.FullName}
				case "/repos/owner/repo-1/check-runs/1":
					response = map[string]any{"id": 1, "head_sha": event.CheckRun.HeadSHA, "status": "completed", "conclusion": "success", "started_at": started, "completed_at": now, "app": event.CheckRun.App, "url": "https://api.github.com/repos/owner/repo-1/check-runs/1"}
				default:
					t.Fatal("unexpected history lookup", req.URL.Path)
				}
				b, err := json.Marshal(response)
				require.NoError(t, err)
				return &http.Response{StatusCode: 200, Header: coreHeaders(5000, int64(1010-rest), logical.Add(15*time.Minute)), Body: io.NopCloser(strings.NewReader(string(b)))}, nil
			})
			r.sweepExternalChecks(interrupted)
			require.Equal(t, 1, graph)
			require.Zero(t, rest)
			require.Equal(t, int64(1010), r.externalCoreRate.remaining)
			require.Zero(t, count("external_check_verifications"))
			overview, err := p.Summary(ctx, 0, 0, true)
			require.NoError(t, err)
			require.Equal(t, tc.phase != "current", overview.Checks.Complete)

			logical = now.Add(15 * time.Minute)
			r.observeExternalCoreRate(coreHeaders(5000, 1010, logical.Add(15*time.Minute)), logical)
			r.sweepExternalChecks(ctx)
			if tc.historyFirst {
				require.Equal(t, 1, graph, "the next usable sweep is a whole historical opportunity")
				require.Equal(t, 2, rest)
				require.Equal(t, 1, count("external_check_verifications"))
				logical = now.Add(30 * time.Minute)
				r.observeExternalCoreRate(coreHeaders(5000, 1010, logical.Add(15*time.Minute)), logical)
				r.sweepExternalChecks(ctx)
				require.Greater(t, graph, 1, "one history opportunity must not starve current work")
			} else {
				require.Greater(t, graph, 1, "ordinary cancellation does not reserve a wall-protection history turn")
			}
			require.Equal(t, 1, count("check_run_observations"))
		})
	}
}

func TestCurrentPRWallHistoryTurnWaitsForUsableRESTAndConsumesOverlaps(t *testing.T) {
	p := CurrentPRProjection{historyWallNext: true, historyWideNext: true, tinyHistoryNext: true}
	reserve, run := p.allocateTurn(false, true, false)
	require.True(t, run, "REST-only quota restriction does not block current")
	require.Zero(t, reserve)
	require.True(t, p.historyWallNext, "history opportunity survives unavailable REST allowance")

	reserve, run = p.allocateTurn(true, true, true)
	require.False(t, run, "the restored usable history lane receives the whole turn")
	require.Zero(t, reserve)
	require.True(t, p.historyWallNext, "allocation alone does not settle the promise")
	require.True(t, p.historyWideNext)
	require.True(t, p.tinyHistoryNext)
	wire := &externalSweepTransport{dispatched: 1}
	p.settleHistoryWallTurn(context.Background(), wire, 0, false, false)
	require.False(t, p.historyWallNext)
	require.False(t, p.historyWideNext)
	require.False(t, p.tinyHistoryNext)

	reserve, run = p.allocateTurn(true, false, false)
	require.True(t, run, "normal current opportunity resumes after one history turn")
	require.Equal(t, 4, reserve)
}

func TestCurrentPRWallHistoryTurnClearsWhenNoRetainedIdentitiesRemain(t *testing.T) {
	db, _ := testProjectionDB(t)
	now := time.Now().UTC()
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	r.externalClock = func() time.Time { return now }
	require.NoError(t, r.EnableExternalCheckVerification(db))
	p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
	require.NoError(t, err)
	require.NoError(t, r.EnableCurrentPRProjection(p))
	p.historyWallNext = true
	r.client.Transport = externalCheckMockTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("empty admitted inventory and history cannot dispatch")
		return nil, nil
	})
	r.sweepExternalChecks(context.Background())
	require.False(t, p.historyWallNext, "removed retained identities no longer need a reserved history turn")
}

// A wall-reserved turn can itself be interrupted before the first wire.
// Its debt must survive the subsequent current-only opportunity without
// allocating a second provider budget.
func TestCurrentPRWallHistoryPromiseSurvivesInterruptedReservedTurn(t *testing.T) {
	db, count := testProjectionDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	logical := now
	event := externalCheckStateFixture().Observation.Event
	event.Repository = models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}
	event.CheckRun.ID = 1
	event.CheckRun.Name = "history"
	event.CheckRun.HeadSHA = fmt.Sprintf("%040x", 1)
	started := now.Add(-2 * time.Hour)
	event.CheckRun.StartedAt = &started
	_, err := db.StoreCheckRunObservation(ctx, event, "historical", started)
	require.NoError(t, err)
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	r.externalClock = func() time.Time { return logical }
	r.externalDispatchWait = func(_ context.Context, d time.Duration) error { logical = logical.Add(d); return nil }
	store := &wallBeforeHistoryList{externalCheckReconciliationStore: db}
	require.NoError(t, r.EnableExternalCheckVerification(store))
	p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
	require.NoError(t, err)
	require.NoError(t, r.EnableCurrentPRProjection(p))

	firstCtx, cancelFirst := context.WithCancelCause(ctx)
	defer cancelFirst(nil)
	graph, rest := 0, 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodPost {
			graph++
			if graph == 1 {
				cancelFirst(errExternalCheckSweepDeadline)
				return nil, req.Context().Err()
			}
			return &http.Response{StatusCode: 200, Header: http.Header{"X-Ratelimit-Resource": {"graphql"}}, Body: io.NopCloser(strings.NewReader(string(syntheticGraphQLResponse(t, req, nil, logical, 4900-graph))))}, nil
		}
		require.Equal(t, http.MethodGet, req.Method)
		rest++
		var response any
		switch req.URL.Path {
		case "/repos/owner/repo-1":
			response = map[string]any{"id": event.Repository.ID, "full_name": event.Repository.FullName}
		case "/repos/owner/repo-1/check-runs/1":
			response = map[string]any{"id": 1, "head_sha": event.CheckRun.HeadSHA, "status": "completed", "conclusion": "success", "started_at": started, "completed_at": now, "app": event.CheckRun.App, "url": "https://api.github.com/repos/owner/repo-1/check-runs/1"}
		default:
			t.Fatal("unexpected history lookup", req.URL.Path)
		}
		b, err := json.Marshal(response)
		require.NoError(t, err)
		return &http.Response{StatusCode: 200, Header: coreHeaders(5000, int64(1010-rest), logical.Add(15*time.Minute)), Body: io.NopCloser(strings.NewReader(string(b)))}, nil
	})
	sweep := func(at time.Time, remaining int64, sweepCtx context.Context) {
		logical = at
		r.observeExternalCoreRate(coreHeaders(5000, remaining, logical.Add(15*time.Minute)), logical)
		r.sweepExternalChecks(sweepCtx)
	}
	sweep(now, 1010, firstCtx)
	require.Equal(t, 1, graph)
	require.Zero(t, rest)

	secondCtx, cancelSecond := context.WithCancelCause(ctx)
	defer cancelSecond(nil)
	store.cancel = cancelSecond
	sweep(now.Add(15*time.Minute), 1010, secondCtx)
	require.Equal(t, 1, graph, "reserved history gets this opportunity before current")
	require.Zero(t, rest, "history listing wall prevented even its first wire")
	require.Zero(t, count("external_check_verifications"))

	sweep(now.Add(30*time.Minute), 1000, ctx)
	require.Equal(t, 2, graph, "unavailable REST floor still permits bounded current")
	require.Zero(t, rest)

	sweep(now.Add(45*time.Minute), 1010, ctx)
	require.Equal(t, 2, graph, "interrupted promise must survive until first restored usable history wire")
	require.Equal(t, 2, rest)
	require.Equal(t, 1, count("external_check_verifications"))
	require.Equal(t, 1, count("check_run_observations"))

	sweep(now.Add(60*time.Minute), 1010, ctx)
	require.Greater(t, graph, 2, "actual historical progress settles the promise and current resumes")
}

type emptyHistoryCandidates struct {
	externalCheckReconciliationStore
	calls int
}

func (s *emptyHistoryCandidates) ListExternalCheckScheduledCandidates(context.Context, time.Time, time.Time, int64, int64, int, bool, database.ExternalCheckVerificationSchedule) ([]database.ExternalCheckVerificationCandidate, error) {
	s.calls++
	return nil, nil
}

func TestCurrentPRWallHistoryPromiseSettlesCompleteEmptyScan(t *testing.T) {
	db, _ := testProjectionDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	logical := now
	event := externalCheckStateFixture().Observation.Event
	event.Repository = models.CheckRepository{ID: 4_000_000_001, FullName: "owner/repo-1"}
	event.CheckRun.ID = 1
	event.CheckRun.Name = "history"
	event.CheckRun.HeadSHA = fmt.Sprintf("%040x", 1)
	started := now.Add(-2 * time.Hour)
	event.CheckRun.StartedAt = &started
	_, err := db.StoreCheckRunObservation(ctx, event, "historical", started)
	require.NoError(t, err)
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	r.externalClock = func() time.Time { return logical }
	store := &emptyHistoryCandidates{externalCheckReconciliationStore: db}
	require.NoError(t, r.EnableExternalCheckVerification(store))
	p, err := NewCurrentPRProjection(db, nil, r.externalTime, 30*time.Minute, 24*time.Hour)
	require.NoError(t, err)
	require.NoError(t, r.EnableCurrentPRProjection(p))
	p.historyWallNext = true
	graph := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, http.MethodPost, req.Method, "complete empty history selection must not dispatch REST")
		graph++
		return &http.Response{StatusCode: 200, Header: http.Header{"X-Ratelimit-Resource": {"graphql"}}, Body: io.NopCloser(strings.NewReader(string(syntheticGraphQLResponse(t, req, nil, logical, 4900-graph))))}, nil
	})
	r.observeExternalCoreRate(coreHeaders(5000, 1010, logical.Add(15*time.Minute)), logical)
	r.sweepExternalChecks(ctx)
	require.Zero(t, graph, "history gets its reserved opportunity")
	require.Positive(t, store.calls)
	require.Zero(t, r.external.upperID, "historical cursor completed without eligible candidates")
	require.False(t, p.historyWallNext, "confirmed empty scan settles the promise without inventing a wire")

	logical = now.Add(15 * time.Minute)
	r.observeExternalCoreRate(coreHeaders(5000, 1010, logical.Add(15*time.Minute)), logical)
	r.sweepExternalChecks(ctx)
	require.Equal(t, 1, graph, "an empty retained-history population cannot starve current")
}

func TestCurrentPRWallHistoryInterruptedOpportunityAlternatesAndRetainsPromise(t *testing.T) {
	p := CurrentPRProjection{historyWallNext: true, historyWideNext: true, tinyHistoryNext: true}
	wire := &externalSweepTransport{}
	reserve, run := p.allocateTurn(true, true, true)
	require.Zero(t, reserve)
	require.False(t, run)
	p.settleHistoryWallTurn(context.Background(), wire, 0, false, false)
	require.True(t, p.historyWallNext)
	require.True(t, p.historyWideNext)
	require.True(t, p.tinyHistoryNext)

	reserve, run = p.allocateTurn(true, true, true)
	require.Zero(t, reserve)
	require.True(t, run, "blocked history must yield one current opportunity")
	p.settleHistoryWallTurn(context.Background(), wire, 0, true, false)
	require.True(t, p.historyWallNext)

	reserve, run = p.allocateTurn(true, true, true)
	require.Zero(t, reserve)
	require.False(t, run, "promise survives alternating current work")
	p.settleHistoryWallTurn(context.Background(), wire, 0, false, true)
	require.False(t, p.historyWallNext, "completed empty scan settles without actual wire")
	require.False(t, p.historyWideNext)
	require.False(t, p.tinyHistoryNext)
}

func TestCurrentGraphQLHTTPBackoffRequiresQualifiedResetAndSharedClock(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second).Add(3 * time.Hour)
	primaryReset := strconv.FormatInt(now.Add(45*time.Minute).Unix(), 10)
	farReset := strconv.FormatInt(now.Add(3*time.Hour).Unix(), 10)
	for _, tc := range []struct {
		name                              string
		status                            int
		retry, resource, remaining, reset []string
		prior, want                       time.Duration
		bodyRate, ordinary                bool
	}{
		{name: "future shared clock retry-after", status: 503, retry: []string{"1200"}, want: 20 * time.Minute},
		{name: "qualified 429 graphQL reset", status: 429, resource: []string{"graphql"}, remaining: []string{"0"}, reset: []string{primaryReset}, want: 45 * time.Minute},
		{name: "qualified 403 graphQL reset", status: 403, resource: []string{"graphql"}, remaining: []string{"0"}, reset: []string{primaryReset}, want: 45 * time.Minute},
		{name: "core reset cannot extend graphQL refusal", status: 429, resource: []string{"core"}, remaining: []string{"0"}, reset: []string{primaryReset}, want: 15 * time.Minute},
		{name: "missing quota category", status: 429, remaining: []string{"0"}, reset: []string{primaryReset}, want: 15 * time.Minute},
		{name: "duplicated category", status: 429, resource: []string{"graphql", "graphql"}, remaining: []string{"0"}, reset: []string{primaryReset}, want: 15 * time.Minute},
		{name: "duplicated remaining", status: 429, resource: []string{"graphql"}, remaining: []string{"0", "0"}, reset: []string{primaryReset}, want: 15 * time.Minute},
		{name: "duplicated reset", status: 429, resource: []string{"graphql"}, remaining: []string{"0"}, reset: []string{primaryReset, primaryReset}, want: 15 * time.Minute},
		{name: "far-future reset", status: 429, resource: []string{"graphql"}, remaining: []string{"0"}, reset: []string{farReset}, want: 15 * time.Minute},
		{name: "nonzero remaining cannot extend", status: 429, resource: []string{"graphql"}, remaining: []string{"7"}, reset: []string{primaryReset}, want: 15 * time.Minute},
		{name: "retry-after longer than qualified reset", status: 503, retry: []string{"3600"}, resource: []string{"graphql"}, remaining: []string{"0"}, reset: []string{primaryReset}, want: time.Hour},
		{name: "existing stronger window never shortened", status: 429, retry: []string{"1200"}, resource: []string{"graphql"}, remaining: []string{"0"}, reset: []string{primaryReset}, prior: 75 * time.Minute, want: 75 * time.Minute},
		{name: "ambiguous retry hints", status: 503, retry: []string{"3600", "1200"}, want: 15 * time.Minute},
		{name: "nonempty duplicate retry hint still stops", status: 503, retry: []string{"", "1200"}, want: 15 * time.Minute},
		{name: "typed HTTP200 rate reset retained", status: 200, resource: []string{"graphql"}, remaining: []string{"0"}, reset: []string{primaryReset}, bodyRate: true, want: 45 * time.Minute},
		{name: "typed HTTP200 wrong category minimum", status: 200, resource: []string{"core"}, remaining: []string{"0"}, reset: []string{primaryReset}, bodyRate: true, want: 15 * time.Minute},
		{name: "ordinary SSO denial not rate limited", status: 403, ordinary: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &RunReconciler{interval: 15 * time.Minute, externalClock: func() time.Time { return now }}
			if tc.prior != 0 {
				r.retryAt = now.Add(tc.prior)
			}
			h := http.Header{
				http.CanonicalHeaderKey("Retry-After"):           tc.retry,
				http.CanonicalHeaderKey("X-RateLimit-Resource"):  tc.resource,
				http.CanonicalHeaderKey("X-RateLimit-Remaining"): tc.remaining,
				http.CanonicalHeaderKey("X-RateLimit-Reset"):     tc.reset,
			}
			body := "{\"message\":\"fixture denial\"}"
			if tc.bodyRate {
				body = "{\"data\":null,\"errors\":[{\"type\":\"RATE_LIMITED\"}]}"
			}
			page, err := r.readCurrentGraphQLResponse(&http.Response{StatusCode: tc.status, Header: h, Body: io.NopCloser(strings.NewReader(body))}, currentpr.BatchPage{ActualDispatches: 1})
			require.Equal(t, 1, page.ActualDispatches)
			if tc.ordinary {
				require.Error(t, err)
				require.NotErrorIs(t, err, currentpr.ErrSharedBackoff)
				require.True(t, r.retryAt.IsZero())
				return
			}
			if tc.bodyRate {
				require.NoError(t, err)
				require.True(t, currentpr.BodyHasSharedBackoff(page.Body))
			} else {
				require.ErrorIs(t, err, currentpr.ErrSharedBackoff)
			}
			require.Equal(t, tc.want, r.retryAt.Sub(now))
		})
	}
}
