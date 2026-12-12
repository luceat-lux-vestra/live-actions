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

	candidates, err := db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 0, 42, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.EqualValues(t, 41, candidates[0].ID)

	changed, err := db.CompleteReconciledRun(ctx, candidates[0], models.WorkflowRun{ID: 41, Status: models.JobStatusCompleted, Conclusion: "failure", UpdatedAt: old.Add(-time.Minute), RunStartedAt: time.Time{}})
	require.NoError(t, err)
	require.False(t, changed)

	// An intervening webhook update invalidates the snapshot.
	run.UpdatedAt = old.Add(time.Minute)
	_, err = db.AddOrUpdateRun(ctx, run, run.UpdatedAt)
	require.NoError(t, err)
	changed, err = db.CompleteReconciledRun(ctx, candidates[0], models.WorkflowRun{ID: 41, Status: models.JobStatusCompleted, Conclusion: "failure", UpdatedAt: now, RunStartedAt: time.Time{}})
	require.NoError(t, err)
	require.False(t, changed)

	candidates, err = db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 0, 42, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	changed, err = db.CompleteReconciledRun(ctx, candidates[0], models.WorkflowRun{ID: 41, Status: models.JobStatusCompleted, Conclusion: "failure", UpdatedAt: now, RunStartedAt: time.Time{}})
	require.NoError(t, err)
	require.True(t, changed)
	changed, err = db.CompleteReconciledRun(ctx, candidates[0], models.WorkflowRun{ID: 41, Status: models.JobStatusCompleted, Conclusion: "success", UpdatedAt: now, RunStartedAt: time.Time{}})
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

func TestRunReconciliationPersistsAuthoritativeStart(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-2 * time.Hour)
	for _, tc := range []struct {
		name      string
		status    models.JobStatus
		existing  time.Time
		confirmed time.Time
		want      time.Time
	}{
		{"missing start webhook", models.JobStatusRequested, time.Time{}, old.Add(time.Minute), old.Add(time.Minute)},
		{"correct existing start", models.JobStatusInProgress, old, old.Add(time.Minute), old.Add(time.Minute)},
		{"preserve existing start", models.JobStatusInProgress, old, time.Time{}, old},
		{"preserve missing start", models.JobStatusRequested, time.Time{}, time.Time{}, time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDB(t)
			ctx := context.Background()
			run := newRun(41, tc.status)
			run.CreatedAt, run.UpdatedAt, run.RunStartedAt = old, old, tc.existing
			run.HtmlUrl = "https://github.com/owner/repo/actions/runs/41"
			_, err := db.AddOrUpdateRun(ctx, run, old)
			require.NoError(t, err)

			candidates, err := db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 0, 42, 20)
			require.NoError(t, err)
			require.Len(t, candidates, 1)
			changed, err := db.CompleteReconciledRun(ctx, candidates[0], models.WorkflowRun{ID: 41, Status: models.JobStatusCompleted, Conclusion: "success", UpdatedAt: now, RunStartedAt: tc.confirmed})
			require.NoError(t, err)
			require.True(t, changed)

			runs, _, err := db.GetWorkflowRunsPaginated(ctx, 1, 20, "", "completed")
			require.NoError(t, err)
			require.Len(t, runs, 1)
			require.True(t, tc.want.Equal(runs[0].RunStartedAt), "expected start %v, got %v", tc.want, runs[0].RunStartedAt)
			require.Equal(t, "success", runs[0].Conclusion)
		})
	}
}

func TestRunReconciliationScanBound(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-2 * time.Hour)
	add := func(id int64) {
		run := newRun(id, models.JobStatusInProgress)
		run.CreatedAt, run.UpdatedAt = old, old
		_, err := db.AddOrUpdateRun(ctx, run, old)
		require.NoError(t, err)
	}

	upperID, err := db.RunReconciliationUpperID(ctx)
	require.NoError(t, err)
	require.Zero(t, upperID)
	add(41)
	add(42)
	upperID, err = db.RunReconciliationUpperID(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 42, upperID)
	add(43)

	candidates, err := db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 0, upperID, 1)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.EqualValues(t, 41, candidates[0].ID)
	candidates, err = db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 41, upperID, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.EqualValues(t, 42, candidates[0].ID)
	candidates, err = db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 42, upperID, 20)
	require.NoError(t, err)
	require.Empty(t, candidates)

	upperID, err = db.RunReconciliationUpperID(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 43, upperID)
	candidates, err = db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 42, upperID, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.EqualValues(t, 43, candidates[0].ID)
}

func TestReconciliationAttemptGuardAndRepositoryRename(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-2 * time.Hour)
	run := newRun(41, models.JobStatusInProgress)
	run.RunAttempt, run.CreatedAt, run.UpdatedAt, run.RunStartedAt = 1, old, old, old
	run.HtmlUrl = "https://github.com/owner/old/actions/runs/41"
	run.RepositoryName = "old"
	changed, err := db.AddOrUpdateRun(ctx, run, old)
	require.NoError(t, err)
	require.True(t, changed)
	candidates, err := db.ListRunReconciliationCandidates(ctx, now, 0, 41, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	done := run
	done.Status, done.Conclusion, done.UpdatedAt = models.JobStatusCompleted, "failure", now
	done.RepositoryName, done.HtmlUrl = "new", "https://github.com/owner/new/actions/runs/41"
	done.RunAttempt = 0
	changed, err = db.CompleteReconciledRun(ctx, candidates[0], done)
	require.NoError(t, err)
	require.False(t, changed)
	done.RunAttempt = 1
	changed, err = db.CompleteReconciledRun(ctx, candidates[0], done)
	require.NoError(t, err)
	require.True(t, changed)
	runs, _, err := db.GetWorkflowRunsPaginated(ctx, 1, 10, "new", "completed")
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.Equal(t, done.HtmlUrl, runs[0].HtmlUrl)
	require.EqualValues(t, 1, runs[0].RunAttempt)

	// A rerun can finish even if its intermediate events are lost.
	done.RunAttempt, done.Conclusion = 2, "success"
	done.UpdatedAt = now.Add(time.Minute)
	changed, err = db.AddOrUpdateRun(ctx, done, done.UpdatedAt)
	require.NoError(t, err)
	require.True(t, changed)
	done.RunAttempt, done.Conclusion = 1, "failure"
	changed, err = db.AddOrUpdateRun(ctx, done, now)
	require.NoError(t, err)
	require.False(t, changed)
	runs, _, err = db.GetWorkflowRunsPaginated(ctx, 1, 10, "new", "completed")
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.EqualValues(t, 2, runs[0].RunAttempt)
	require.Equal(t, "success", runs[0].Conclusion)
}

func TestReconciliationCannotOverwriteNewAttemptWithIdenticalTimestamps(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	run := newRun(41, models.JobStatusInProgress)
	run.CreatedAt, run.UpdatedAt, run.RunAttempt = now, now, 1
	_, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	candidates, err := db.ListRunReconciliationCandidates(ctx, now, 0, 41, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	run.RunAttempt = 2
	changed, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.True(t, changed)
	run.Status, run.Conclusion = models.JobStatusCompleted, "success"
	changed, err = db.CompleteReconciledRun(ctx, candidates[0], run)
	require.NoError(t, err)
	require.False(t, changed)
}

func TestReconciliationMissingStartDoesNotReuseEarlierAttempt(t *testing.T) {
	for _, previousAttempt := range []int64{0, 1, 2} {
		db := newTestDB(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)
		old := now.Add(-2 * time.Hour)
		run := newRun(41, models.JobStatusInProgress)
		run.RunAttempt, run.CreatedAt, run.UpdatedAt, run.RunStartedAt = previousAttempt, old, old, old
		_, err := db.AddOrUpdateRun(ctx, run, old)
		require.NoError(t, err)
		candidates, err := db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 0, 41, 20)
		require.NoError(t, err)
		require.Len(t, candidates, 1)
		done := models.WorkflowRun{ID: 41, Status: models.JobStatusCompleted, Conclusion: "success", UpdatedAt: now, RunAttempt: 3}
		changed, err := db.CompleteReconciledRun(ctx, candidates[0], done)
		require.NoError(t, err)
		require.True(t, changed)
		runs, _, err := db.GetWorkflowRunsPaginated(ctx, 1, 10, "", "")
		require.NoError(t, err)
		require.Len(t, runs, 1)
		require.True(t, runs[0].RunStartedAt.IsZero())
	}
}

func TestCleanupPreservesRecentRerunActivity(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-48 * time.Hour)
	for _, id := range []int64{41, 42, 43} {
		run := newRun(id, models.JobStatusCompleted)
		run.CreatedAt, run.UpdatedAt, run.RunStartedAt = old, old, old
		run.RunAttempt = 1
		_, err := db.AddOrUpdateRun(ctx, run, old)
		require.NoError(t, err)
		if id == 41 || id == 42 {
			run.RunAttempt, run.UpdatedAt, run.RunStartedAt = 2, now, now
			if id == 41 {
				run.Status = models.JobStatusInProgress
			}
			changed, err := db.AddOrUpdateRun(ctx, run, now)
			require.NoError(t, err)
			require.True(t, changed)
		}
	}
	_, _, _, err := db.CleanupOldData(ctx, 24*time.Hour)
	require.NoError(t, err)
	runs, _, err := db.GetWorkflowRunsPaginated(ctx, 1, 10, "", "")
	require.NoError(t, err)
	require.Len(t, runs, 2)
	for _, run := range runs {
		require.Contains(t, []int64{41, 42}, run.ID)
		require.EqualValues(t, 2, run.RunAttempt)
	}
}

func TestCleanupPreservesRecentlyFinishedJobs(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-48 * time.Hour)
	run := newRun(41, models.JobStatusCompleted)
	run.CreatedAt, run.UpdatedAt, run.RunStartedAt = old, old, old
	_, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	for _, id := range []int64{1, 2} {
		job := newJob(id, models.JobStatusCompleted)
		job.RunID, job.CreatedAt, job.StartedAt, job.CompletedAt = 41, old, old, old.Add(time.Minute)
		if id == 1 {
			job.CompletedAt = now
		}
		_, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
	}
	_, _, _, err = db.CleanupOldData(ctx, 24*time.Hour)
	require.NoError(t, err)
	jobs, err := db.GetWorkflowJobsByRunID(ctx, 41)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.EqualValues(t, 1, jobs[0].ID)
	runs, _, err := db.GetWorkflowRunsPaginated(ctx, 1, 10, "", "")
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.EqualValues(t, 41, runs[0].ID)
}

func TestCleanupIgnoresSyntheticStaleCompletionTime(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-48 * time.Hour)
	run := newRun(41, models.JobStatusInProgress)
	run.CreatedAt, run.UpdatedAt, run.RunStartedAt = old, old, old
	_, err := db.AddOrUpdateRun(ctx, run, old)
	require.NoError(t, err)
	job := newJob(1, models.JobStatusQueued)
	job.RunID, job.CreatedAt, job.StartedAt = 41, old, old
	_, err = db.AddOrUpdateJob(ctx, job, old)
	require.NoError(t, err)
	_, err = db.writeDB.ExecContext(ctx, "UPDATE workflow_jobs SET status = 'stale', completed_at = ? WHERE id = 1", now.Format(time.RFC3339))
	require.NoError(t, err)
	runs, jobs, _, err := db.CleanupOldData(ctx, 24*time.Hour)
	require.NoError(t, err)
	require.EqualValues(t, 1, jobs)
	require.EqualValues(t, 1, runs)
}
