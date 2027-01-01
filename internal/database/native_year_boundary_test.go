package database

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func nativeBoundaryTime(t *testing.T, raw string) time.Time {
	t.Helper()
	var ts time.Time
	require.NoError(t, json.Unmarshal([]byte(raw), &ts))
	require.False(t, ts.IsZero())
	return ts
}

// Go admits valid four-digit local RFC3339 timestamps whose UTC instant
// crosses the four-digit year range. Native writes must not destroy the
// provider representation or the API's instant on normalization.
func TestNativeUTCYearBoundaryRoundTrip(t *testing.T) {
	for _, raw := range []string{`"9999-12-31T23:59:59-00:01"`, `"0000-01-01T00:00:00+00:01"`} {
		t.Run(raw, func(t *testing.T) {
			db := newTestDB(t)
			ctx := context.Background()
			now := time.Now().UTC()
			ts := nativeBoundaryTime(t, raw)
			job := newJob(1, models.JobStatusCompleted)
			job.CreatedAt, job.StartedAt, job.CompletedAt = ts, ts, ts
			job.Conclusion = "success"
			_, err := db.AddOrUpdateJob(ctx, job, now)
			require.NoError(t, err)
			got, err := db.GetWorkflowJobByID(ctx, 1)
			require.NoError(t, err)
			require.True(t, ts.Equal(got.CreatedAt) && ts.Equal(got.StartedAt) && ts.Equal(got.CompletedAt))
			run := newRun(1, models.JobStatusCompleted)
			run.CreatedAt, run.RunStartedAt, run.UpdatedAt = ts, ts, ts
			_, err = db.AddOrUpdateRun(ctx, run, now)
			require.NoError(t, err)
			runs, total, err := db.GetWorkflowRunsPaginated(ctx, 1, 20, "", "")
			require.NoError(t, err)
			require.Equal(t, 1, total)
			require.Len(t, runs, 1)
			require.True(t, ts.Equal(runs[0].CreatedAt) && ts.Equal(runs[0].RunStartedAt) && ts.Equal(runs[0].UpdatedAt))
		})
	}
}

// Completion repairs must use the same formatter rather than converting the
// provider's representable local timestamp to an unrepresentable UTC string.
func TestNativeBoundaryCompletionRepairs(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	finish := nativeBoundaryTime(t, `"9999-12-31T23:59:59-00:01"`)
	job := newJob(1, models.JobStatusStale)
	job.CreatedAt = now.Add(-time.Hour)
	job.RunAttempt = 1
	_, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	candidates, err := db.ListJobReconciliationCandidates(ctx, now, 0, 1, 1)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	done := job
	done.Status, done.Conclusion = models.JobStatusCompleted, "success"
	done.StartedAt, done.CompletedAt = finish, finish
	changed, err := db.CompleteReconciledJob(ctx, candidates[0], done)
	require.NoError(t, err)
	require.True(t, changed)
	got, err := db.GetWorkflowJobByID(ctx, job.ID)
	require.NoError(t, err)
	require.True(t, got.StartedAt.Equal(finish) && got.CompletedAt.Equal(finish))

	job.ID = 2
	_, err = db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	done.ID = job.ID
	changed, err = db.AddOrUpdateJob(ctx, done, now)
	require.NoError(t, err)
	require.True(t, changed)
	got, err = db.GetWorkflowJobByID(ctx, job.ID)
	require.NoError(t, err)
	require.True(t, got.StartedAt.Equal(finish) && got.CompletedAt.Equal(finish))
}

func TestNativeBoundaryRunReconciliation(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	finish := nativeBoundaryTime(t, `"9999-12-31T23:59:59-00:01"`)
	run := newRun(1, models.JobStatusInProgress)
	run.CreatedAt, run.UpdatedAt = now.Add(-time.Hour), now.Add(-time.Hour)
	run.RunAttempt = 1
	_, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	candidates, err := db.ListRunReconciliationCandidates(ctx, now, 0, 1, 1)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	run.Status, run.Conclusion = models.JobStatusCompleted, "success"
	run.RunStartedAt, run.UpdatedAt = finish, finish
	changed, err := db.CompleteReconciledRun(ctx, candidates[0], run)
	require.NoError(t, err)
	require.True(t, changed)
	runs, total, err := db.GetWorkflowRunsPaginated(ctx, 1, 20, "", "")
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, runs, 1)
	require.True(t, runs[0].RunStartedAt.Equal(finish) && runs[0].UpdatedAt.Equal(finish))
}
