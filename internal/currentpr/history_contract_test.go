package currentpr

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
)

// Exact synthetic reproduction of the measured population shape. The API
// inventory is independently supplied and intentionally includes one never
// observed identity. No webhook terminal is synthesized and no API is called.
func TestCurrentGraphQLWorkerHistory290IsImmutable(t *testing.T) {
	logger.InitLogger("error")
	writer, reader, err := database.InitDB(filepath.Join(t.TempDir(), "current-head-projection.db"))
	require.NoError(t, err)
	db := database.NewDBWrapper(writer, reader).(*database.DBWrapper)
	t.Cleanup(func() { db.StopExternalQueries(); _ = reader.Close(); _ = writer.Close() })
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	cutoff := now.Add(-24 * time.Hour)
	repoID := func(n int) int64 { return 4_000_000_000 + int64(n) }
	for id := 1; id <= 290; id++ {
		group := (id-1)%278 + 1
		n := (group-1)%19 + 1
		eventTime := now.Add(-time.Hour)
		if id > 93 {
			eventTime = now.Add(-48 * time.Hour)
		}
		event := models.CheckRunEvent{Action: "created", Repository: models.CheckRepository{ID: repoID(n), FullName: fmt.Sprintf("owner/repo-%d", n)}, CheckRun: models.CheckRun{ID: int64(id), Name: "observed-history", HeadSHA: fmt.Sprintf("%040x", group), Status: "in_progress", StartedAt: &eventTime, App: &models.CheckApp{ID: 4, Slug: "dominant-observed-provider", Name: "Observed provider"}}}
		_, err = db.StoreCheckRunObservation(ctx, event, fmt.Sprintf("observation-%d", id), eventTime)
		require.NoError(t, err)
	}
	before, err := db.SummarizeExternalChecks(ctx, 0, 0, true, cutoff)
	require.NoError(t, err)
	require.Equal(t, int64(93), before.Running)
	require.Equal(t, int64(197), before.Stale)
	require.Zero(t, before.Completed)
	inv, err := db.ListCurrentPRRepositoryInventory(ctx, nil)
	require.NoError(t, err)
	require.Len(t, inv.Repositories, 19)
	require.False(t, inv.Truncated)
	var unique int
	require.NoError(t, reader.QueryRowContext(ctx, `SELECT COUNT(*) FROM(SELECT DISTINCT repository_id,json_extract(snapshot,'$.check_run.head_sha') FROM check_run_observations)`).Scan(&unique))
	require.Equal(t, 278, unique)
	current := map[int][]int{1: {96, 115, 134}, 2: {97, 10000}}
	expected := map[string]bool{}
	for _, heads := range current {
		for _, h := range heads {
			expected[fmt.Sprintf("%040x", h)] = true
		}
	}
	for _, active := range before.Active {
		if active.Category == "running" {
			for _, h := range current {
				for _, v := range h {
					require.NotEqual(t, int64(v), active.CheckRunID)
				}
			}
		}
	}
	var w Worker
	calls := 0
	observedHeads := map[string]bool{}
	mock := func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
		data := map[string]json.RawMessage{}
		calls++
		for i, alias := range req.Aliases {
			suffix := fmt.Sprint(i)
			name := req.Variables["name"+suffix].(string)
			var n int
			_, err = fmt.Sscanf(name, "repo-%d", &n)
			require.NoError(t, err)
			repo := Repo{ID: fmt.Sprintf("R_demo_%d", n), FullDatabaseID: BigID(repoID(n)), NameWithOwner: "owner/" + name}
			if value, ok := req.Variables["sha"+suffix]; ok {
				oid := value.(string)
				require.True(t, expected[oid])
				require.False(t, observedHeads[oid])
				observedHeads[oid] = true
				statusCount := 0
				rows := []any{check("CR_current_"+oid, "IN_PROGRESS", repo, oid, "new-current-provider", 10)}
				if oid == fmt.Sprintf("%040x", 10000) {
					statusCount = 1
					rows = append(rows, status("SC_new", "external-context", "PENDING", repo, oid))
				}
				data[alias] = headPage(t, repo, oid, 1, statusCount, false, "", rows...)
			} else {
				rows := []any{}
				for _, h := range current[n] {
					rows = append(rows, map[string]any{"number": h, "state": "OPEN", "baseRepository": identity(repo), "headRepository": identity(repo), "headRefOid": fmt.Sprintf("%040x", h)})
				}
				data[alias] = repoPage(t, repo, len(rows), false, "", rows...)
			}
		}
		return BatchPage{Body: batchBody(t, data, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4900 - calls, ResetAt: now.Add(time.Hour)}, nil), ActualDispatches: 1}, nil
	}
	used, e := w.Advance(ctx, inv, mock, func() time.Time { return now }, 30*time.Minute, 40, 2, nil)
	require.NoError(t, e)
	require.Equal(t, calls, used)
	result := w.Summary(inv, now, 30*time.Minute, true)
	require.True(t, result.Checks.Complete)
	require.True(t, result.Statuses.Complete)
	require.Equal(t, 5, result.Checks.Running)
	require.Zero(t, result.Checks.Pending)
	require.Equal(t, 1, result.Statuses.Pending)
	require.Equal(t, 5, len(observedHeads))
	require.True(t, observedHeads[fmt.Sprintf("%040x", 10000)])
	after, e := db.SummarizeExternalChecks(ctx, 0, 0, true, cutoff)
	require.NoError(t, e)
	require.True(t, reflect.DeepEqual(before, after), "retained overview and active preview must remain exactly unchanged")
	for table, want := range map[string]int{"check_run_observations": 290, "external_check_verifications": 0, "commit_status_observations": 0, "workflow_runs": 0, "webhook_admission_receipts": 0} {
		var count int
		require.NoError(t, reader.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count))
		require.Equal(t, want, count, table)
	}
	t.Logf("raw running93/stale197, historical HEADs278, current open-HEAD running5 incl unseen, status pending1 separate, %d injected dispatches; exact raw/history/native/receipt parity", used)
}
