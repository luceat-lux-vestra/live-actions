package database

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

// The actual native event parser accepts syntactically valid RFC3339
// numeric offsets outside SQLite's own date-function offset range.
func acceptedOffsetTime(t *testing.T, at time.Time, offset int) time.Time {
	t.Helper()
	wire := at.In(time.FixedZone("fixture-offset", offset)).Format(time.RFC3339)
	var ts time.Time
	require.NoError(t, json.Unmarshal([]byte(strconv.Quote(wire)), &ts))
	require.True(t, at.Equal(ts))
	return ts
}

func TestNativeJobWideOffsetAnalyticsAndStorage(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	recent := newJob(1, models.JobStatusCompleted)
	recent.CreatedAt = acceptedOffsetTime(t, now.Add(-3*time.Minute), -23*3600-59*60)
	recent.StartedAt = acceptedOffsetTime(t, now.Add(-2*time.Minute), 15*3600)
	recent.CompletedAt = acceptedOffsetTime(t, now.Add(-time.Minute), 23*3600+59*60)
	recent.Conclusion = "failure"
	recent.Labels = []string{"recent"}
	old := newJob(2, models.JobStatusCompleted)
	old.CreatedAt = acceptedOffsetTime(t, now.Add(-4*time.Hour), 15*3600)
	old.StartedAt = old.CreatedAt.Add(20 * time.Minute)
	old.CompletedAt = old.StartedAt.Add(30 * time.Minute)
	old.Conclusion = "success"
	old.Labels = []string{"old"}
	for _, job := range []models.WorkflowJob{recent, old} {
		changed, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
		require.True(t, changed)
	}
	var created, started, completed string
	require.NoError(t, db.readDB.QueryRowContext(ctx, "SELECT created_at,started_at,completed_at FROM workflow_jobs WHERE id=1").Scan(&created, &started, &completed))
	m, _, err := db.GetMetricsSummary(ctx, time.Hour)
	require.NoError(t, err)
	f, err := db.GetFailureAnalytics(ctx, time.Hour, "")
	require.NoError(t, err)
	labels, err := db.GetLabelDemandSummary(ctx, time.Hour, "")
	require.NoError(t, err)
	t.Logf("stored %s / %s / %s; queue=%v runtime=%v completed=%d failed=%d labels=%+v", created, started, completed, m["avg_queue_time"], m["avg_run_time"], f.TotalCompleted, f.TotalFailed, labels)
	require.Equal(t, recent.CreatedAt.UTC().Format(time.RFC3339), created)
	require.Equal(t, recent.StartedAt.UTC().Format(time.RFC3339), started)
	require.Equal(t, recent.CompletedAt.UTC().Format(time.RFC3339), completed)
	require.InDelta(t, 60, m["avg_queue_time"], .1)
	require.InDelta(t, 60, m["avg_run_time"], .1)
	require.EqualValues(t, 1, f.TotalFailed)
	require.EqualValues(t, 1, f.TotalCompleted)
	require.Len(t, labels, 1)
	require.Equal(t, "recent", labels[0].Label)
}

func TestNativeJobWideOffsetStaleCleanup(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	young := newJob(1, models.JobStatusInProgress)
	young.CreatedAt = acceptedOffsetTime(t, now.Add(-3*time.Minute), -23*3600-59*60)
	young.StartedAt = young.CreatedAt.Add(time.Minute)
	old := newJob(2, models.JobStatusInProgress)
	old.CreatedAt = acceptedOffsetTime(t, now.Add(-3*time.Hour), 15*3600)
	old.StartedAt = old.CreatedAt.Add(time.Minute)
	for _, job := range []models.WorkflowJob{young, old} {
		_, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
	}
	marked, err := db.CleanupStaleJobs(ctx, time.Hour)
	require.NoError(t, err)
	t.Logf("wide offset cleanup marked=%d want=1", marked)
	require.EqualValues(t, 1, marked)
	a, err := db.GetWorkflowJobByID(ctx, young.ID)
	require.NoError(t, err)
	b, err := db.GetWorkflowJobByID(ctx, old.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusInProgress, a.Status)
	require.Equal(t, models.JobStatusStale, b.Status)
}

func TestNativeRunWideOffsetReconciliationCAS(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	run := newRun(1, models.JobStatusInProgress)
	run.RunAttempt = 1
	run.CreatedAt = acceptedOffsetTime(t, now.Add(-3*time.Hour), 23*3600+59*60)
	run.RunStartedAt = acceptedOffsetTime(t, now.Add(-2*time.Hour), -23*3600-59*60)
	run.UpdatedAt = acceptedOffsetTime(t, now.Add(-2*time.Hour), 15*3600)
	changed, err := db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.True(t, changed)
	var created, started, updated string
	require.NoError(t, db.readDB.QueryRowContext(ctx, "SELECT created_at,run_started_at,updated_at FROM workflow_runs WHERE id=1").Scan(&created, &started, &updated))
	candidates, err := db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 0, 1, 5)
	require.NoError(t, err)
	t.Logf("run timestamps %s/%s/%s aged candidates=%d", created, started, updated, len(candidates))
	require.Equal(t, run.CreatedAt.UTC().Format(time.RFC3339), created)
	require.Equal(t, run.RunStartedAt.UTC().Format(time.RFC3339), started)
	require.Equal(t, run.UpdatedAt.UTC().Format(time.RFC3339), updated)
	require.Len(t, candidates, 1)
	first := candidates[0]
	require.True(t, first.ObservedAt.Equal(run.UpdatedAt))
	run.UpdatedAt = acceptedOffsetTime(t, now.Add(-90*time.Minute), -23*3600-59*60)
	changed, err = db.AddOrUpdateRun(ctx, run, now)
	require.NoError(t, err)
	require.True(t, changed)
	completion := run
	completion.Status = models.JobStatusCompleted
	completion.Conclusion = "success"
	completion.UpdatedAt = acceptedOffsetTime(t, now.Add(-time.Minute), 23*3600+59*60)
	changed, err = db.CompleteReconciledRun(ctx, first, completion)
	require.NoError(t, err)
	require.False(t, changed, "older raw snapshot cannot overwrite newer normalized update")
	candidates, err = db.ListRunReconciliationCandidates(ctx, now.Add(-time.Hour), 0, 1, 5)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	changed, err = db.CompleteReconciledRun(ctx, candidates[0], completion)
	require.NoError(t, err)
	require.True(t, changed)
}

// A real new mutation may normalize old raw timestamp strings without
// changing their instant; stale reconciliation snapshots must still use
// the exact selected raw fields and cannot overwrite that mutation.
func TestNativeJobLegacyOffsetNormalizationPreservesCAS(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	job := newJob(1, models.JobStatusInProgress)
	job.RunAttempt = 1
	job.CreatedAt = acceptedOffsetTime(t, now.Add(-4*time.Hour), 9*3600)
	job.StartedAt = job.CreatedAt.Add(time.Minute)
	seedLegacyOffsetJob(ctx, t, db, job, now)
	_, err := db.writeDB.ExecContext(ctx, "UPDATE workflow_jobs SET updated_at=? WHERE id=?", now.Add(-2*time.Hour).Format(time.RFC3339), job.ID)
	require.NoError(t, err)
	candidates, err := db.ListJobReconciliationCandidates(ctx, now.Add(-time.Hour), 0, job.ID, 5)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	before := candidates[0]
	require.Contains(t, before.CreatedRaw, "+09:00")
	changed, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	require.True(t, changed)
	complete := job
	complete.Status = models.JobStatusCompleted
	complete.Conclusion = "success"
	complete.CompletedAt = acceptedOffsetTime(t, now.Add(-time.Minute), 23*3600+59*60)
	changed, err = db.CompleteReconciledJob(ctx, before, complete)
	require.NoError(t, err)
	require.False(t, changed)
	candidates, err = db.ListJobReconciliationCandidates(ctx, now.Add(time.Hour), 0, job.ID, 5)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.Equal(t, job.CreatedAt.UTC().Format(time.RFC3339), candidates[0].CreatedRaw)
	changed, err = db.CompleteReconciledJob(ctx, candidates[0], complete)
	require.NoError(t, err)
	require.True(t, changed)
	var completedRaw string
	require.NoError(t, db.readDB.QueryRowContext(ctx, "SELECT completed_at FROM workflow_jobs WHERE id=?", job.ID).Scan(&completedRaw))
	require.Equal(t, complete.CompletedAt.UTC().Format(time.RFC3339), completedRaw)
}
