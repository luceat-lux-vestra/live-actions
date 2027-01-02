package database

import (
	"context"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestNativeRunPaginationOrdersMixedTimestampInstants(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for _, fixture := range []struct {
		id         int64
		repo       string
		conclusion string
		created    time.Time
		legacy     string
	}{
		{41, "owner/repo", "failure", now.Add(-2 * time.Hour), "2026-12-01T19:00:00+09:00"},
		{12, "owner/repo", "failure", now.Add(-time.Hour), ""},
		{13, "owner/repo", "failure", now.Add(-time.Hour), "2026-12-01T04:00:00-07:00"},
		{99, "owner/repo", "failure", now, "2026-12-02T03:00:00+15:00"},
		{50, "owner/other", "failure", now, ""},
		{60, "owner/repo", "success", now, ""},
	} {
		run := newRun(fixture.id, models.JobStatusCompleted)
		run.RepositoryName = fixture.repo
		run.Conclusion = fixture.conclusion
		run.CreatedAt = fixture.created
		changed, err := db.AddOrUpdateRun(ctx, run, now)
		require.NoError(t, err)
		require.True(t, changed)
		if fixture.legacy != "" {
			_, err := db.writeDB.ExecContext(ctx, "UPDATE workflow_runs SET created_at=? WHERE id=?", fixture.legacy, run.ID)
			require.NoError(t, err)
		}
	}
	for page, expected := range [][]int64{{13, 12}, {41, 99}} {
		runs, total, err := db.GetWorkflowRunsPaginated(ctx, page+1, 2, "owner/repo", "failure")
		require.NoError(t, err)
		require.Equal(t, 4, total)
		require.Len(t, runs, 2)
		require.Equal(t, expected, []int64{runs[0].ID, runs[1].ID})
	}
	runs, total, err := db.GetWorkflowRunsPaginated(ctx, 1, 6, "", "")
	require.NoError(t, err)
	require.Equal(t, 6, total)
	require.Len(t, runs, 6)
	require.Equal(t, []int64{60, 50, 13, 12, 41, 99},
		[]int64{runs[0].ID, runs[1].ID, runs[2].ID, runs[3].ID, runs[4].ID, runs[5].ID})
}

func TestNativeJobOrderingPreservesAttemptThenInstantThenID(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for _, fixture := range []struct {
		id      int64
		attempt int
		created time.Time
		legacy  string
	}{
		{41, 2, now.Add(-2 * time.Hour), "2026-12-01T19:00:00+09:00"},
		{12, 2, now.Add(-time.Hour), ""},
		{13, 2, now.Add(-time.Hour), "2026-12-01T04:00:00-07:00"},
		{99, 2, now, "2026-12-02T03:00:00+15:00"},
		{50, 1, now, ""},
		{60, 3, now.Add(-3 * time.Hour), ""},
	} {
		job := newJob(fixture.id, models.JobStatusCompleted)
		job.RunID = 100
		job.RunAttempt = int64(fixture.attempt)
		job.CreatedAt = fixture.created
		changed, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
		require.True(t, changed)
		if fixture.legacy != "" {
			_, err := db.writeDB.ExecContext(ctx, "UPDATE workflow_jobs SET created_at=? WHERE id=?", fixture.legacy, job.ID)
			require.NoError(t, err)
		}
	}
	jobs, err := db.GetWorkflowJobsByRunID(ctx, 100)
	require.NoError(t, err)
	require.Len(t, jobs, 6)
	require.Equal(t, []int64{60, 13, 12, 41, 99, 50},
		[]int64{jobs[0].ID, jobs[1].ID, jobs[2].ID, jobs[3].ID, jobs[4].ID, jobs[5].ID})
}

// Job-status filters still exclude older attempts even when their creation
// times look more recent than the matching current-attempt runs.
func TestNativeRunJobStatusPaginationPreservesAttemptFilter(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for _, id := range []int64{1, 2, 3} {
		run := newRun(id, models.JobStatusInProgress)
		run.RunAttempt = 2
		run.CreatedAt = now.Add(-time.Duration(id) * time.Hour)
		changed, err := db.AddOrUpdateRun(ctx, run, now)
		require.NoError(t, err)
		require.True(t, changed)
		job := newJob(id, models.JobStatusQueued)
		job.RunID = id
		job.RunAttempt = 2
		if id == 1 {
			job.RunAttempt = 1
		}
		changed, err = db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
		require.True(t, changed)
	}
	_, err := db.writeDB.ExecContext(ctx, "UPDATE workflow_runs SET created_at=? WHERE id=3", "2026-12-01T18:00:00+09:00")
	require.NoError(t, err)
	for page, expectedID := range []int64{2, 3} {
		runs, total, err := db.GetWorkflowRunsPaginated(ctx, page+1, 1, "owner/repo", "queued")
		require.NoError(t, err)
		require.Equal(t, 2, total)
		require.Len(t, runs, 1)
		require.Equal(t, expectedID, runs[0].ID)
	}
}
