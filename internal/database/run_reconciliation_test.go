package database

import (
	"context"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestRunReconciliationCompareAndSet(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-2 * time.Hour)
	run := newRun(41, models.JobStatusInProgress)
	run.CreatedAt, run.UpdatedAt = old, old
	run.HtmlUrl = "https://github.com/owner/repo/actions/runs/41"
	_, err := db.AddOrUpdateRun(ctx, run, old)
	require.NoError(t, err)
	fresh := newRun(42, models.JobStatusInProgress)
	fresh.UpdatedAt = now
	_, err = db.AddOrUpdateRun(ctx, fresh, now)
	require.NoError(t, err)

	candidates, err := db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 0, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.EqualValues(t, 41, candidates[0].ID)

	changed, err := db.CompleteReconciledRun(ctx, candidates[0], "failure", old.Add(-time.Minute))
	require.NoError(t, err)
	require.False(t, changed)

	// An intervening webhook update invalidates the snapshot.
	run.UpdatedAt = old.Add(time.Minute)
	_, err = db.AddOrUpdateRun(ctx, run, run.UpdatedAt)
	require.NoError(t, err)
	changed, err = db.CompleteReconciledRun(ctx, candidates[0], "failure", now)
	require.NoError(t, err)
	require.False(t, changed)

	candidates, err = db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 0, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	changed, err = db.CompleteReconciledRun(ctx, candidates[0], "failure", now)
	require.NoError(t, err)
	require.True(t, changed)
	changed, err = db.CompleteReconciledRun(ctx, candidates[0], "success", now)
	require.NoError(t, err)
	require.False(t, changed)

	// Older webhook deliveries cannot reopen an authoritative completion.
	changed, err = db.AddOrUpdateRun(ctx, run, old)
	require.NoError(t, err)
	require.False(t, changed)
	runs, _, err := db.GetWorkflowRunsPaginated(ctx, 1, 20, "", "completed")
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.Equal(t, "failure", runs[0].Conclusion)
}
