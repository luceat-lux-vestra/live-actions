package database

import (
	"context"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestJobCountsObservationOrdersRESTAndSSE(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	first, err := db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, first.Epoch)
	require.Positive(t, first.Revision)
	unchanged, err := db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, first.Revision, unchanged.Revision)

	_, err = db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusInProgress), time.Now())
	require.NoError(t, err)
	summary, observation, err := db.GetMetricsSummary(ctx, time.Hour)
	require.NoError(t, err)
	require.Equal(t, float64(1), summary["running_jobs"])
	require.Equal(t, first.Epoch, observation.Epoch)
	require.Equal(t, 1, observation.RunningJobs)
	require.Equal(t, first.Revision+1, observation.Revision)
	unchanged, err = db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, observation.Revision, unchanged.Revision)

	_, err = db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusCompleted), time.Now())
	require.NoError(t, err)
	last, err := db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, first.Epoch, last.Epoch)
	require.Equal(t, observation.Revision+1, last.Revision)
	require.Zero(t, last.RunningJobs)
	require.Zero(t, last.QueuedJobs)
}

func TestObservationRunCountsMatchGlobalFilters(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now()
	for i, status := range []models.JobStatus{models.JobStatusInProgress, models.JobStatusRequested, models.JobStatusCompleted, models.JobStatusRequested} {
		run := newRun(int64(i+1), status)
		run.RunAttempt = 2
		_, err := db.AddOrUpdateRun(ctx, run, now)
		require.NoError(t, err)
	}
	for i, spec := range []struct {
		runID   int64
		attempt int64
		status  models.JobStatus
	}{
		{1, 2, models.JobStatusInProgress},
		{1, 2, models.JobStatusInProgress},
		{1, 2, models.JobStatusQueued},
		{1, 2, models.JobStatusQueued},
		{2, 0, models.JobStatusQueued},
		{3, 1, models.JobStatusQueued},
		{3, 3, models.JobStatusQueued},
		{5, 2, models.JobStatusQueued},
	} {
		job := newJob(int64(i+1), spec.status)
		job.RunID = spec.runID
		job.RunAttempt = spec.attempt
		_, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
	}
	counts, err := db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, counts.RunningJobs)
	// The older attempt and orphan are counted as jobs, but do not create
	// additional matching workflow runs.
	require.Equal(t, 6, counts.QueuedJobs)
	require.Equal(t, 1, counts.RunningRuns)
	require.Equal(t, 3, counts.QueuedRuns)
	running, queued, err := db.GetCurrentJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, counts.RunningJobs, running)
	require.Equal(t, counts.QueuedJobs, queued)
	for _, spec := range []struct {
		status models.JobStatus
		count  int
	}{
		{models.JobStatusInProgress, counts.RunningRuns},
		{models.JobStatusQueued, counts.QueuedRuns},
	} {
		_, total, err := db.GetWorkflowRunsPaginated(ctx, 1, 10, "", string(spec.status))
		require.NoError(t, err)
		require.Equal(t, spec.count, total)
	}
	summary, observed, err := db.GetMetricsSummary(ctx, time.Hour)
	require.NoError(t, err)
	require.Equal(t, float64(counts.RunningRuns), summary["running_runs"])
	require.Equal(t, float64(counts.QueuedRuns), summary["queued_runs"])
	require.Equal(t, counts.Revision, observed.Revision)

	// A run-only transition must advance the same shared revision.
	run := newRun(6, models.JobStatusInProgress)
	run.RunAttempt = 1
	_, err = db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	changed, err := db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, observed.Revision+1, changed.Revision)
	require.Equal(t, counts.RunningJobs, changed.RunningJobs)
	require.Equal(t, counts.RunningRuns+1, changed.RunningRuns)
}

func TestObservationGateHonorsCancellation(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	_, err := db.ObserveJobCounts(context.Background())
	require.NoError(t, err)
	db.countObservationGate <- struct{}{}
	defer func() { <-db.countObservationGate }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := db.ObserveJobCounts(ctx)
		done <- err
	}()
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("canceled observation did not return while gate was occupied")
	}
}

func TestMetricsSummaryRejectsFailedPeriodAggregate(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()

	_, err := db.writeDB.ExecContext(ctx, "DROP TABLE metrics_snapshots")
	require.NoError(t, err)
	// Live counts remain available independently of the historical aggregate.
	_, err = db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	_, observation, err := db.GetMetricsSummary(ctx, time.Hour)
	require.ErrorContains(t, err, "failed to get peak demand")
	require.Equal(t, models.MetricsUpdateEvent{}, observation)
}
