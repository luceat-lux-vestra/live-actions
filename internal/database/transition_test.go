package database

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestDB returns a DBWrapper backed by a fresh on-disk SQLite database in
// the test's temp directory, so each test gets full isolation including
// schema migrations.
func newTestDB(t *testing.T) DatabaseInterface {
	t.Helper()
	logger.InitLogger("error")
	dir := t.TempDir()
	w, r, err := InitDB(filepath.Join(dir, "t.db"))
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = w.Close()
		_ = r.Close()
	})
	return NewDBWrapper(w, r)
}

func newJob(id int64, status models.JobStatus) models.WorkflowJob {
	return models.WorkflowJob{
		ID:        id,
		Name:      "test-job",
		Status:    status,
		Labels:    []string{"ubuntu-latest"},
		CreatedAt: time.Now(),
		RunID:     id * 10,
	}
}

func newRun(id int64, status models.JobStatus) models.WorkflowRun {
	return models.WorkflowRun{
		ID:             id,
		Name:           "test-run",
		Status:         status,
		RepositoryName: "owner/repo",
		CreatedAt:      time.Now(),
	}
}

// ---- AddOrUpdateJob transition rules ------------------------------------

func TestAddOrUpdateJob_AcceptsLifecycleProgression(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	for _, status := range []models.JobStatus{
		models.JobStatusQueued,
		models.JobStatusInProgress,
		models.JobStatusCompleted,
	} {
		updated, err := db.AddOrUpdateJob(ctx, newJob(1, status), time.Now())
		require.NoError(t, err)
		assert.True(t, updated, "status %s should be applied", status)
	}

	got, err := db.GetWorkflowJobByID(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, models.JobStatusCompleted, got.Status)
}

func TestAddOrUpdateJob_RejectsLowerPriorityAfterInProgress(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	_, err := db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusInProgress), time.Now())
	require.NoError(t, err)

	// Late-arriving `queued` event must NOT downgrade an in_progress job.
	updated, err := db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusQueued), time.Now())
	require.NoError(t, err)
	assert.False(t, updated)

	got, err := db.GetWorkflowJobByID(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, models.JobStatusInProgress, got.Status)
}

func TestAddOrUpdateJob_RejectsCancelledOverwritingCompleted(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	_, err := db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusCompleted), time.Now())
	require.NoError(t, err)

	// `cancelled` and `completed` share priority 5; the existing terminal
	// state must be preserved.
	updated, err := db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusCancelled), time.Now())
	require.NoError(t, err)
	assert.False(t, updated)

	got, err := db.GetWorkflowJobByID(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, models.JobStatusCompleted, got.Status)
}

func TestAddOrUpdateJob_StaleIsTerminalAndBlocksFurtherWrites(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	_, err := db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusStale), time.Now())
	require.NoError(t, err)

	for _, status := range []models.JobStatus{
		models.JobStatusInProgress,
		models.JobStatusQueued,
		models.JobStatusCompleted,
	} {
		updated, err := db.AddOrUpdateJob(ctx, newJob(1, status), time.Now())
		require.NoError(t, err)
		assert.False(t, updated, "stale must reject incoming %s", status)
	}

	got, err := db.GetWorkflowJobByID(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, models.JobStatusStale, got.Status)
}

func TestAddOrUpdateJob_IdempotentTerminalReplay(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	_, err := db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusCompleted), time.Now())
	require.NoError(t, err)

	// Replaying the same terminal status is a no-op (false, nil) — not an
	// error, and the row remains unchanged.
	updated, err := db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusCompleted), time.Now())
	require.NoError(t, err)
	assert.False(t, updated)
}

func TestAddOrUpdateJob_RejectsUnknownStatus(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	updated, err := db.AddOrUpdateJob(ctx, newJob(1, models.JobStatus("nonsense")), time.Now())
	require.NoError(t, err)
	assert.False(t, updated)

	// Row must not exist.
	got, err := db.GetWorkflowJobByID(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, int64(0), got.ID)
}

// ---- AddOrUpdateRun transition rules ------------------------------------

func TestAddOrUpdateRun_RejectsLowerPriorityAfterInProgress(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	_, err := db.AddOrUpdateRun(ctx, newRun(1, models.JobStatusInProgress), time.Now())
	require.NoError(t, err)

	updated, err := db.AddOrUpdateRun(ctx, newRun(1, models.JobStatusRequested), time.Now())
	require.NoError(t, err)
	assert.False(t, updated)
}

func TestAddOrUpdateRun_RejectsCancelledOverwritingCompleted(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	_, err := db.AddOrUpdateRun(ctx, newRun(1, models.JobStatusCompleted), time.Now())
	require.NoError(t, err)

	updated, err := db.AddOrUpdateRun(ctx, newRun(1, models.JobStatusCancelled), time.Now())
	require.NoError(t, err)
	assert.False(t, updated)
}

func TestAddOrUpdateRun_RejectsUnknownStatus(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	updated, err := db.AddOrUpdateRun(ctx, newRun(1, models.JobStatus("queued")), time.Now())
	// "queued" is NOT a valid run status (only requested/in_progress/
	// completed/cancelled). Reject without error.
	require.NoError(t, err)
	assert.False(t, updated)
}

// ---- Status priority helpers --------------------------------------------

func TestJobStatusPriority_OrdersLifecycleMonotonically(t *testing.T) {
	order := []models.JobStatus{
		models.JobStatusWaiting,
		models.JobStatusQueued,
		models.JobStatusRequested,
		models.JobStatusInProgress,
		models.JobStatusCompleted,
	}
	prev, _ := models.JobStatusPriority(order[0])
	for _, s := range order[1:] {
		p, ok := models.JobStatusPriority(s)
		require.True(t, ok)
		assert.Greater(t, p, prev, "priority of %s must be > previous", s)
		prev = p
	}

	// Unknown sentinel is rejected.
	_, ok := models.JobStatusPriority(models.JobStatus("xxx"))
	assert.False(t, ok)
}

func TestAddOrUpdateRunAttempts(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	run := newRun(1, models.JobStatusCompleted)
	run.RunAttempt, run.UpdatedAt, run.Conclusion = 1, now, "failure"
	changed, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.True(t, changed)
	run.RunAttempt, run.Status, run.Conclusion = 2, models.JobStatusInProgress, ""
	run.UpdatedAt = now.Add(time.Minute)
	changed, err = db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.True(t, changed)
	for _, attempt := range []int64{0, 1} {
		late := run
		late.RunAttempt, late.Status, late.Conclusion = attempt, models.JobStatusCompleted, "failure"
		changed, err := db.AddOrUpdateRun(ctx, late, now)
		require.NoError(t, err)
		require.False(t, changed)
	}
	run.Status, run.Conclusion = models.JobStatusCompleted, "success"
	changed, err = db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.True(t, changed)
	run.Status = models.JobStatusInProgress
	changed, err = db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.False(t, changed)
	runs, _, err := db.GetWorkflowRunsPaginated(ctx, 1, 10, "", "")
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.EqualValues(t, 2, runs[0].RunAttempt)
	require.Equal(t, "success", runs[0].Conclusion)
}

func TestLegacyTerminalRunRequiresNewerRerunEvidence(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	run := newRun(1, models.JobStatusCompleted)
	run.UpdatedAt, run.Conclusion = now, "failure"
	_, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	run.RunAttempt, run.Status = 2, models.JobStatusInProgress
	changed, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.False(t, changed)
	run.UpdatedAt = now.Add(time.Minute)
	changed, err = db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.True(t, changed)
}

func TestWorkflowJobAttemptEvidence(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	run := newRun(10, models.JobStatusInProgress)
	run.RunAttempt, run.UpdatedAt = 2, now
	_, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	job := newJob(1, models.JobStatusCompleted)
	job.RunID, job.RunAttempt, job.Conclusion = 10, 1, "failure"
	_, err = db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	job.ID, job.RunAttempt, job.Status, job.Conclusion = 2, 2, models.JobStatusQueued, ""
	_, err = db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	job.RunAttempt, job.Status = 0, models.JobStatusInProgress
	_, err = db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	got, err := db.GetWorkflowJobByID(ctx, 2)
	require.NoError(t, err)
	require.EqualValues(t, 2, got.RunAttempt)
	job.RunAttempt, job.Status = 1, models.JobStatusCompleted
	changed, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	require.False(t, changed)
	jobs, err := db.GetWorkflowJobsByRunID(ctx, 10)
	require.NoError(t, err)
	require.Len(t, jobs, 2)
	require.EqualValues(t, 2, jobs[0].RunAttempt)
	require.EqualValues(t, 1, jobs[1].RunAttempt)

	job.ID, job.RunAttempt, job.Conclusion = 3, 0, "success"
	_, err = db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	job.RunAttempt = 2
	changed, err = db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	require.True(t, changed)
	got, err = db.GetWorkflowJobByID(ctx, 3)
	require.NoError(t, err)
	require.EqualValues(t, 2, got.RunAttempt)
}

func TestLegacyTerminalRunEnrichesOnlyMatchingAttemptEvidence(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	run := newRun(1, models.JobStatusCompleted)
	run.UpdatedAt, run.Conclusion = now, "failure"
	_, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	replay := run
	replay.RunAttempt, replay.Conclusion = 1, "success"
	changed, err := db.AddOrUpdateRun(ctx, replay, now)
	require.NoError(t, err)
	require.False(t, changed)
	replay.Conclusion, replay.UpdatedAt = "failure", now.Add(time.Second)
	changed, err = db.AddOrUpdateRun(ctx, replay, now)
	require.NoError(t, err)
	require.False(t, changed)
	replay.UpdatedAt = now
	changed, err = db.AddOrUpdateRun(ctx, replay, now)
	require.NoError(t, err)
	require.True(t, changed)
	runs, _, err := db.GetWorkflowRunsPaginated(ctx, 1, 10, "", "")
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.EqualValues(t, 1, runs[0].RunAttempt)
	require.Equal(t, "failure", runs[0].Conclusion)
}

func TestQueuedFilterKeepsUnknownAndNewerAttemptEvidence(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	for i, attempt := range []int64{0, 1, 2, 3} {
		id := int64(i + 1)
		run := newRun(id, models.JobStatusInProgress)
		run.RunAttempt, run.UpdatedAt = 2, now
		_, err := db.AddOrUpdateRun(ctx, run, now)
		require.NoError(t, err)
		job := newJob(id, models.JobStatusQueued)
		job.RunID, job.RunAttempt = id, attempt
		_, err = db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
	}
	runs, total, err := db.GetWorkflowRunsPaginated(ctx, 1, 10, "", "queued")
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Len(t, runs, 3)
	for _, run := range runs {
		require.NotEqualValues(t, 2, run.ID)
	}
}

func TestLateJobAttemptEnrichesCompletedJobWithoutRegression(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	job := newJob(1, models.JobStatusCompleted)
	job.RunID, job.Conclusion = 41, "success"
	job.CompletedAt = now
	_, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	late := job
	late.Status, late.Conclusion, late.RunAttempt = models.JobStatusQueued, "", 2
	late.CompletedAt = time.Time{}
	changed, err := db.AddOrUpdateJob(ctx, late, now.Add(time.Second))
	require.NoError(t, err)
	require.True(t, changed)
	got, err := db.GetWorkflowJobByID(ctx, job.ID)
	require.NoError(t, err)
	require.EqualValues(t, 2, got.RunAttempt)
	require.Equal(t, models.JobStatusCompleted, got.Status)
	require.Equal(t, "success", got.Conclusion)
	require.False(t, got.CompletedAt.IsZero())
}

func TestStaleCleanupBeforeLateAttemptEnrichmentReturnsNoLifecycleWrite(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	job := newJob(1, models.JobStatusQueued)
	job.RunID, job.CreatedAt = 41, now.Add(-2*time.Hour)
	_, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	marked, err := db.CleanupStaleJobs(ctx, time.Hour)
	require.NoError(t, err)
	require.EqualValues(t, 1, marked)
	job.Status, job.RunAttempt = models.JobStatusInProgress, 2
	job.StartedAt = now
	result, err := db.MutateWorkflowJob(ctx, job, now)
	require.NoError(t, err)
	require.True(t, result.Changed)
	require.False(t, result.LifecycleWrite)
	require.Equal(t, models.JobStatus("stale"), result.PreviousStatus)
	got, err := db.GetWorkflowJobByID(ctx, job.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatus("stale"), got.Status)
	require.EqualValues(t, 2, got.RunAttempt)
}

func TestLegacyTerminalRunWithoutRecordedUpdateCannotReopen(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	run := newRun(1, models.JobStatusCompleted)
	run.CreatedAt, run.UpdatedAt, run.Conclusion = now.Add(-time.Hour), time.Time{}, "success"
	changed, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.True(t, changed)
	run.RunAttempt, run.Status, run.UpdatedAt, run.Conclusion = 2, models.JobStatusInProgress, now, ""
	changed, err = db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.False(t, changed)
	runs, _, err := db.GetWorkflowRunsPaginated(ctx, 1, 10, "", "")
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.Equal(t, models.JobStatusCompleted, runs[0].Status)
	require.Equal(t, "success", runs[0].Conclusion)
	require.Zero(t, runs[0].RunAttempt)
}

func TestMatchingLegacyRerunCompletionEnrichesAttempt(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	run := newRun(1, models.JobStatusCompleted)
	run.UpdatedAt, run.Conclusion = now, "success"
	_, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	job := newJob(1, models.JobStatusQueued)
	job.RunID, job.RunAttempt = run.ID, 1
	_, err = db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	run.RunAttempt = 2
	changed, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.True(t, changed)
	runs, _, err := db.GetWorkflowRunsPaginated(ctx, 1, 10, "", "")
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.EqualValues(t, 2, runs[0].RunAttempt)
	require.Equal(t, "success", runs[0].Conclusion)
	require.True(t, now.Equal(runs[0].UpdatedAt))
	runs, _, err = db.GetWorkflowRunsPaginated(ctx, 1, 10, "", "queued")
	require.NoError(t, err)
	require.Empty(t, runs)
}

func TestSameStatusJobAttemptEnrichmentPreservesLifecycle(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	job := newJob(1, models.JobStatusInProgress)
	job.RunID, job.StartedAt = 41, now
	_, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	job.RunAttempt, job.StartedAt = 2, time.Time{}
	result, err := db.MutateWorkflowJob(ctx, job, now)
	require.NoError(t, err)
	require.True(t, result.Changed)
	require.False(t, result.LifecycleWrite)
	got, err := db.GetWorkflowJobByID(ctx, job.ID)
	require.NoError(t, err)
	require.EqualValues(t, 2, got.RunAttempt)
	require.True(t, now.Equal(got.StartedAt))
	require.Equal(t, models.JobStatusInProgress, got.Status)

	// The same enrichment delivery can be replayed after the attempt is known.
	_, err = db.MutateWorkflowJob(ctx, job, now)
	require.NoError(t, err)
	got, err = db.GetWorkflowJobByID(ctx, job.ID)
	require.NoError(t, err)
	require.True(t, now.Equal(got.StartedAt))

	// A newly supplied start time is still accepted for the same status.
	job.StartedAt = now.Add(time.Second)
	_, err = db.MutateWorkflowJob(ctx, job, now)
	require.NoError(t, err)
	got, err = db.GetWorkflowJobByID(ctx, job.ID)
	require.NoError(t, err)
	require.True(t, job.StartedAt.Equal(got.StartedAt))
}

func TestSameStatusJobAttemptEnrichmentAcceptsStartTime(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	job := newJob(1, models.JobStatusInProgress)
	job.RunID, job.StartedAt = 41, time.Time{}
	_, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	job.RunAttempt, job.StartedAt = 2, now
	result, err := db.MutateWorkflowJob(ctx, job, now)
	require.NoError(t, err)
	require.True(t, result.Changed)
	require.False(t, result.LifecycleWrite)
	got, err := db.GetWorkflowJobByID(ctx, job.ID)
	require.NoError(t, err)
	require.EqualValues(t, 2, got.RunAttempt)
	require.True(t, now.Equal(got.StartedAt))
}

func TestAcceptedJobCompletionPreservesOrUpdatesStartTime(t *testing.T) {
	for _, tc := range []struct {
		name     string
		supplied bool
	}{
		{name: "omitted"},
		{name: "explicit", supplied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDB(t)
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Second)
			job := newJob(1, models.JobStatusInProgress)
			job.RunID, job.RunAttempt, job.StartedAt = 41, 2, now
			_, err := db.AddOrUpdateJob(ctx, job, now)
			require.NoError(t, err)

			job.Status, job.Conclusion = models.JobStatusCompleted, "success"
			job.CompletedAt, job.StartedAt = now.Add(time.Minute), time.Time{}
			want := now
			if tc.supplied {
				want = now.Add(time.Second)
				job.StartedAt = want
			}
			result, err := db.MutateWorkflowJob(ctx, job, job.CompletedAt)
			require.NoError(t, err)
			require.True(t, result.Changed)
			require.True(t, result.LifecycleWrite)
			got, err := db.GetWorkflowJobByID(ctx, job.ID)
			require.NoError(t, err)
			require.True(t, want.Equal(got.StartedAt))
			require.True(t, job.CompletedAt.Equal(got.CompletedAt))
			require.Equal(t, models.JobStatusCompleted, got.Status)
			require.Equal(t, "success", got.Conclusion)
			require.EqualValues(t, 2, got.RunAttempt)

			job.StartedAt = time.Time{}
			result, err = db.MutateWorkflowJob(ctx, job, job.CompletedAt)
			require.NoError(t, err)
			require.False(t, result.Changed)
			got, err = db.GetWorkflowJobByID(ctx, job.ID)
			require.NoError(t, err)
			require.True(t, want.Equal(got.StartedAt))
		})
	}
}
