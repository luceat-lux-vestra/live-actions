package database

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestJobReconciliationRepairsActiveAndStaleRows(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	start := now.Add(-2 * time.Hour)
	end := start.Add(time.Minute)
	for i, status := range []models.JobStatus{models.JobStatusInProgress, models.JobStatusStale} {
		job := newJob(int64(i+1), status)
		job.CreatedAt, job.StartedAt = start, start
		job.HtmlUrl = fmt.Sprintf("https://github.com/owner/repo/actions/runs/10/job/%d", job.ID)
		job.RunID = 10
		if i == 0 {
			job.RunAttempt = 1
		} else {
			// Stale cleanup has supplied a later, inferred completion time.
			job.CompletedAt = now
		}
		changed, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
		require.True(t, changed)
	}
	fresh := newJob(3, models.JobStatusQueued)
	_, err := db.AddOrUpdateJob(ctx, fresh, now)
	require.NoError(t, err)
	upper, err := db.JobReconciliationUpperID(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 3, upper)
	candidates, err := db.ListJobReconciliationCandidates(ctx, now.Add(-time.Hour), 0, upper, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.EqualValues(t, 2, candidates[0].ID)
	candidates, err = db.ListJobReconciliationCandidates(ctx, now.Add(time.Minute), 0, 2, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 2)
	for _, c := range candidates {
		done := models.WorkflowJob{ID: c.ID, RunID: c.RunID, RunAttempt: 1,
			Status: models.JobStatusCompleted, Conclusion: "success", CompletedAt: end}
		bad := done
		bad.RunID++
		changed, err := db.CompleteReconciledJob(ctx, c, bad)
		require.NoError(t, err)
		require.False(t, changed)
		bad = done
		bad.CompletedAt = time.Time{}
		changed, err = db.CompleteReconciledJob(ctx, c, bad)
		require.NoError(t, err)
		require.False(t, changed)
		if c.RunAttempt > 0 {
			bad = done
			bad.RunAttempt++
			changed, err = db.CompleteReconciledJob(ctx, c, bad)
			require.NoError(t, err)
			require.False(t, changed)
		}
		changed, err = db.CompleteReconciledJob(ctx, c, done)
		require.NoError(t, err)
		require.True(t, changed)
		done.Conclusion = "failure"
		changed, err = db.CompleteReconciledJob(ctx, c, done)
		require.NoError(t, err)
		require.False(t, changed)
		got, err := db.GetWorkflowJobByID(ctx, c.ID)
		require.NoError(t, err)
		require.Equal(t, models.JobStatusCompleted, got.Status)
		require.Equal(t, "success", got.Conclusion)
		require.EqualValues(t, 1, got.RunAttempt)
		require.True(t, start.Equal(got.StartedAt))
		require.True(t, end.Equal(got.CompletedAt))
	}
}

func TestJobReconciliationCannotOverwriteConcurrentWebhook(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	job := newJob(1, models.JobStatusInProgress)
	job.RunAttempt, job.StartedAt = 1, now
	_, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	candidates, err := db.ListJobReconciliationCandidates(ctx, now.Add(time.Minute), 0, 1, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	job.Status, job.Conclusion, job.CompletedAt = models.JobStatusCompleted, "failure", now.Add(time.Second)
	changed, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	require.True(t, changed)
	job.Conclusion = "success"
	changed, err = db.CompleteReconciledJob(ctx, candidates[0], job)
	require.NoError(t, err)
	require.False(t, changed)
	got, err := db.GetWorkflowJobByID(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, "failure", got.Conclusion)
}

func TestStaleAcceptsValidDelayedCompletionOnly(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	job := newJob(1, models.JobStatusStale)
	job.CreatedAt, job.StartedAt, job.CompletedAt = now.Add(-time.Hour), now.Add(-time.Hour), now
	_, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	job.Status, job.Conclusion, job.CompletedAt = models.JobStatusCompleted, "success", time.Time{}
	result, err := db.MutateWorkflowJob(ctx, job, now)
	require.NoError(t, err)
	require.False(t, result.Changed)
	job.CompletedAt, job.StartedAt, job.RunAttempt = now.Add(-time.Minute), time.Time{}, 1
	result, err = db.MutateWorkflowJob(ctx, job, now)
	require.NoError(t, err)
	require.True(t, result.Changed)
	require.True(t, result.LifecycleWrite)
	require.Equal(t, models.JobStatusStale, result.PreviousStatus)
	got, err := db.GetWorkflowJobByID(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusCompleted, got.Status)
	require.Equal(t, "success", got.Conclusion)
	require.EqualValues(t, 1, got.RunAttempt)
	require.True(t, now.Add(-time.Hour).Equal(got.StartedAt))
	require.True(t, job.CompletedAt.Equal(got.CompletedAt))
	result, err = db.MutateWorkflowJob(ctx, job, now)
	require.NoError(t, err)
	require.False(t, result.Changed)
}

func TestJobReconciliationCoversEverySupportedNonterminalState(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	statuses := []models.JobStatus{
		models.JobStatusWaiting,
		models.JobStatusRequested,
		models.JobStatusQueued,
		models.JobStatusInProgress,
		models.JobStatusStale,
		models.JobStatusCompleted,
		models.JobStatusCancelled,
	}
	for i, status := range statuses {
		job := newJob(int64(i+1), status)
		job.CreatedAt = now.Add(-2 * time.Hour)
		job.RunAttempt = 1
		if status == models.JobStatusCompleted || status == models.JobStatusCancelled {
			job.Conclusion = "cancelled"
			job.CompletedAt = now
		}
		changed, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
		require.True(t, changed)
	}
	upper, err := db.JobReconciliationUpperID(ctx)
	require.NoError(t, err)
	require.EqualValues(t, len(statuses), upper)

	// Fresh nonterminal rows must respect the age gate. Stale is eligible immediately.
	fresh, err := db.ListJobReconciliationCandidates(ctx, now.Add(-time.Hour), 0, upper, 20)
	require.NoError(t, err)
	require.Len(t, fresh, 1)
	require.Equal(t, models.JobStatusStale, fresh[0].Status)

	candidates, err := db.ListJobReconciliationCandidates(ctx, now.Add(time.Minute), 0, upper, 20)
	require.NoError(t, err)
	require.Len(t, candidates, 5)
	for i, c := range candidates {
		require.Equal(t, statuses[i], c.Status)
		done := models.WorkflowJob{
			ID: c.ID, RunID: c.RunID, RunAttempt: 1,
			Status: models.JobStatusCompleted, Conclusion: "success", CompletedAt: now,
		}
		changed, err := db.CompleteReconciledJob(ctx, c, done)
		require.NoError(t, err)
		require.True(t, changed)
		got, err := db.GetWorkflowJobByID(ctx, c.ID)
		require.NoError(t, err)
		require.Equal(t, models.JobStatusCompleted, got.Status)
		require.Equal(t, "success", got.Conclusion)
	}
	remaining, err := db.ListJobReconciliationCandidates(ctx, now.Add(time.Minute), 0, upper, 20)
	require.NoError(t, err)
	require.Empty(t, remaining)
	for i := 5; i < len(statuses); i++ {
		got, err := db.GetWorkflowJobByID(ctx, int64(i+1))
		require.NoError(t, err)
		require.Equal(t, statuses[i], got.Status)
		require.Equal(t, "cancelled", got.Conclusion)
	}
}

func TestJobReconciliationOmittedAttemptPreservesEvidence(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	for _, attempt := range []int64{0, 2} {
		job := newJob(attempt+1, models.JobStatusStale)
		job.RunAttempt = attempt
		_, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
		candidates, err := db.ListJobReconciliationCandidates(ctx, now, job.ID-1, job.ID, 1)
		require.NoError(t, err)
		require.Len(t, candidates, 1)
		done := models.WorkflowJob{
			ID: job.ID, RunID: job.RunID, Status: models.JobStatusCompleted,
			Conclusion: "success", CompletedAt: now,
		}
		changed, err := db.CompleteReconciledJob(ctx, candidates[0], done)
		require.NoError(t, err)
		require.True(t, changed)
		got, err := db.GetWorkflowJobByID(ctx, job.ID)
		require.NoError(t, err)
		require.Equal(t, attempt, got.RunAttempt)
		require.Equal(t, models.JobStatusCompleted, got.Status)
	}
}

func TestJobReconciliationMissingLinkParentSnapshotGuard(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	run := newRun(10, models.JobStatusInProgress)
	run.HtmlUrl = "https://github.com/owner/old/actions/runs/10"
	run.UpdatedAt = now.Add(-time.Minute)
	_, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	job := newJob(1, models.JobStatusStale)
	job.CreatedAt = now.Add(-time.Minute) // completion must not precede fixture creation
	job.RunID = 10
	job.HtmlUrl = ""
	_, err = db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	candidates, err := db.ListJobReconciliationCandidates(ctx, now, 0, 1, 1)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.Equal(t, run.HtmlUrl, candidates[0].ParentURL)
	run.HtmlUrl = "https://github.com/owner/new/actions/runs/10"
	run.UpdatedAt = now
	changed, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.True(t, changed)
	done := models.WorkflowJob{
		ID: job.ID, RunID: 10, RunAttempt: 1, Status: models.JobStatusCompleted,
		Conclusion: "success", CompletedAt: now,
	}
	changed, err = db.CompleteReconciledJob(ctx, candidates[0], done)
	require.NoError(t, err)
	require.False(t, changed)
	candidates, err = db.ListJobReconciliationCandidates(ctx, now, 0, 1, 1)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.Equal(t, run.HtmlUrl, candidates[0].ParentURL)
	changed, err = db.CompleteReconciledJob(ctx, candidates[0], done)
	require.NoError(t, err)
	require.True(t, changed)
}

func TestJobRepairPreservesCreationTimeline(t *testing.T) {
	created := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	for _, method := range []string{"API", "delayed event"} {
		t.Run(method, func(t *testing.T) {
			for _, tc := range []struct {
				name   string
				start  time.Time
				finish time.Time
				accept bool
			}{
				{name: "finish before creation", finish: created.Add(-time.Minute)},
				{name: "start before creation", start: created.Add(-time.Minute), finish: created.Add(time.Minute)},
				{name: "valid omitted start", finish: created, accept: true},
				{name: "valid supplied start", start: created, finish: created.Add(time.Minute), accept: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					db := newTestDB(t)
					ctx := context.Background()
					job := newJob(1, models.JobStatusStale)
					job.CreatedAt = created
					changed, err := db.AddOrUpdateJob(ctx, job, created)
					require.NoError(t, err)
					require.True(t, changed)

					done := job
					done.Status, done.Conclusion = models.JobStatusCompleted, "success"
					done.StartedAt, done.CompletedAt = tc.start, tc.finish
					repair := func(done models.WorkflowJob) (bool, error) {
						if method == "delayed event" {
							result, err := db.MutateWorkflowJob(ctx, done, created)
							return result.Changed, err
						}
						candidates, err := db.ListJobReconciliationCandidates(ctx, created, 0, 1, 1)
						require.NoError(t, err)
						require.Len(t, candidates, 1)
						return db.CompleteReconciledJob(ctx, candidates[0], done)
					}
					changed, err = repair(done)
					require.NoError(t, err)
					require.Equal(t, tc.accept, changed)
					got, err := db.GetWorkflowJobByID(ctx, job.ID)
					require.NoError(t, err)
					if !tc.accept {
						require.Equal(t, models.JobStatusStale, got.Status)
						require.True(t, got.StartedAt.IsZero())
						require.True(t, got.CompletedAt.IsZero())
						done.StartedAt = time.Time{}
						done.CompletedAt = created.Add(time.Minute)
						changed, err = repair(done)
						require.NoError(t, err)
						require.True(t, changed)
						got, err = db.GetWorkflowJobByID(ctx, job.ID)
						require.NoError(t, err)
					}
					require.Equal(t, models.JobStatusCompleted, got.Status)
					require.True(t, got.CreatedAt.Equal(created))
					require.True(t, got.StartedAt.Equal(done.StartedAt))
					require.True(t, got.CompletedAt.Equal(done.CompletedAt))
				})
			}
		})
	}
}
