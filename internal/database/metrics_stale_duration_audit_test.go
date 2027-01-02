package database

import (
	"context"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

// A cleanup-inferred stale job has no observed terminal time; it must not
// add a synthetic completion duration to an actual runtime average.
func TestAuditAverageRuntimeExcludesStaleInference(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	complete := newJob(1, models.JobStatusCompleted)
	complete.CreatedAt = now.Add(-3 * time.Minute)
	complete.StartedAt = now.Add(-2 * time.Minute)
	complete.CompletedAt = now.Add(-time.Minute)
	complete.Conclusion = "success"
	_, err := db.AddOrUpdateJob(ctx, complete, now)
	require.NoError(t, err)
	stale := newJob(2, models.JobStatusInProgress)
	stale.CreatedAt = now.Add(-3 * time.Hour)
	stale.StartedAt = now.Add(-2 * time.Hour)
	_, err = db.AddOrUpdateJob(ctx, stale, now)
	require.NoError(t, err)
	marked, err := db.CleanupStaleJobs(ctx, time.Hour)
	require.NoError(t, err)
	require.EqualValues(t, 1, marked)
	stored, err := db.GetWorkflowJobByID(ctx, stale.ID)
	require.NoError(t, err)
	require.Equal(t, models.JobStatusStale, stored.Status)
	var storedTimestamp string
	require.NoError(t, db.(*DBWrapper).readDB.QueryRowContext(ctx, "SELECT completed_at FROM workflow_jobs WHERE id = ?", stale.ID).Scan(&storedTimestamp))
	require.NotEmpty(t, storedTimestamp)
	summary, _, err := db.GetMetricsSummary(ctx, 24*time.Hour)
	require.NoError(t, err)
	t.Logf("average_runtime=%.2f seconds, expected=60; stale cleanup stored completion=%s", summary["avg_run_time"], storedTimestamp)
	require.InDelta(t, 60.0, summary["avg_run_time"], 0.1)
}

// Invalid reversed times are not measured durations and must not reduce
// averages of valid queue/runtime samples.
func TestAuditTimingAveragesExcludeReversedPairs(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	valid := newJob(1, models.JobStatusCompleted)
	valid.CreatedAt = now.Add(-3 * time.Minute)
	valid.StartedAt = now.Add(-2 * time.Minute)
	valid.CompletedAt = now.Add(-time.Minute)
	valid.Conclusion = "success"
	_, err := db.AddOrUpdateJob(ctx, valid, now)
	require.NoError(t, err)
	invalid := newJob(2, models.JobStatusCompleted)
	invalid.CreatedAt = now.Add(-time.Minute)
	invalid.StartedAt = now.Add(-2 * time.Minute)
	invalid.CompletedAt = now.Add(-3 * time.Minute)
	invalid.Conclusion = "success"
	_, err = db.AddOrUpdateJob(ctx, invalid, now)
	require.NoError(t, err)
	summary, _, err := db.GetMetricsSummary(ctx, time.Hour)
	require.NoError(t, err)
	t.Logf("mixed valid/reversed duration avg_queue=%.2fs avg_runtime=%.2fs; expected each 60s", summary["avg_queue_time"], summary["avg_run_time"])
	require.InDelta(t, 60.0, summary["avg_queue_time"], .1)
	require.InDelta(t, 60.0, summary["avg_run_time"], .1)
}

func TestAuditLabelQueueAverageExcludesReversedPairs(t *testing.T) {
	setAuditTimeZone(t, time.UTC)
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	for i, invalid := range []bool{false, true} {
		job := newJob(int64(i+1), models.JobStatusCompleted)
		job.CreatedAt = now.Add(-3 * time.Minute)
		job.StartedAt = now.Add(-2 * time.Minute)
		if invalid {
			job.CreatedAt = now.Add(-time.Minute)
		}
		job.CompletedAt = now.Add(-30 * time.Second)
		job.Conclusion = "success"
		_, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
	}
	labels, err := db.GetLabelDemandSummary(ctx, time.Hour, "")
	require.NoError(t, err)
	require.Len(t, labels, 1)
	require.EqualValues(t, 2, labels[0].TotalJobs)
	t.Logf("label avg queue seconds=%.2f, expected 60", labels[0].AvgQueueSeconds)
	require.InDelta(t, 60.0, labels[0].AvgQueueSeconds, .1)
}

func TestAuditLabelGroupingCountsEachJobOnceByFirstRecordedLabel(t *testing.T) {
	setAuditTimeZone(t, time.UTC)
	db := newTestDB(t)
	ctx := context.Background()
	job := newJob(1, models.JobStatusInProgress)
	job.Labels = []string{"self-hosted", "linux", "arm64"}
	_, err := db.AddOrUpdateJob(ctx, job, time.Now())
	require.NoError(t, err)
	summary, err := db.GetLabelDemandSummary(ctx, time.Hour, "")
	require.NoError(t, err)
	require.Len(t, summary, 1)
	require.Equal(t, "self-hosted", summary[0].Label)
	require.EqualValues(t, 1, summary[0].TotalJobs)
	counts, err := db.GetCurrentJobCountsByLabel(ctx)
	require.NoError(t, err)
	require.Len(t, counts, 1)
	require.Equal(t, "self-hosted", counts[0].Label)
	require.EqualValues(t, 1, counts[0].Running)
	trend, err := db.GetLabelDemandTrend(ctx, time.Hour, "")
	require.NoError(t, err)
	require.Len(t, trend, 1)
	require.Equal(t, "self-hosted", trend[0].Label)
	require.EqualValues(t, 1, trend[0].Count)
}

// Go callers and hosts are not necessarily UTC. Fixtures deliberately use
// provider-style UTC timestamps, not the host local offset.
func setAuditTimeZone(t *testing.T, loc *time.Location) {
	t.Helper()
	previous := time.Local
	time.Local = loc
	t.Cleanup(func() { time.Local = previous })
}

func TestAuditAnalyticsUTCWindowIndependentOfHostZone(t *testing.T) {
	setAuditTimeZone(t, time.FixedZone("audit-KST", 9*3600))
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	job := newJob(1, models.JobStatusCompleted)
	job.CreatedAt = now.Add(-3 * time.Minute)
	job.StartedAt = now.Add(-2 * time.Minute)
	job.CompletedAt = now.Add(-time.Minute)
	job.Conclusion = "failure"
	_, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	failures, err := db.GetFailureAnalytics(ctx, time.Hour, "")
	require.NoError(t, err)
	trend, err := db.GetFailureTrend(ctx, time.Hour, "")
	require.NoError(t, err)
	labels, err := db.GetLabelDemandSummary(ctx, time.Hour, "")
	require.NoError(t, err)
	labelTrend, err := db.GetLabelDemandTrend(ctx, time.Hour, "")
	require.NoError(t, err)
	t.Logf("UTC recent sample in KST: failure completed=%d, trend=%d, labels=%d, label trend=%d; each expected 1", failures.TotalCompleted, len(trend), len(labels), len(labelTrend))
	require.EqualValues(t, 1, failures.TotalCompleted)
	require.Len(t, trend, 1)
	require.Len(t, labels, 1)
	require.Len(t, labelTrend, 1)
}

func TestAuditStaleCleanupUTCWindowIndependentOfHostZone(t *testing.T) {
	setAuditTimeZone(t, time.FixedZone("audit-KST", 9*3600))
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	young := newJob(1, models.JobStatusInProgress)
	young.CreatedAt = now.Add(-time.Minute)
	young.StartedAt = now.Add(-30 * time.Second)
	older := newJob(2, models.JobStatusInProgress)
	older.CreatedAt = now.Add(-3 * time.Hour)
	older.StartedAt = now.Add(-2 * time.Hour)
	for _, job := range []models.WorkflowJob{young, older} {
		_, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
	}
	count, err := db.CleanupStaleJobs(ctx, time.Hour)
	require.NoError(t, err)
	got, err := db.GetWorkflowJobByID(ctx, young.ID)
	require.NoError(t, err)
	t.Logf("KST cleanup marked=%d, young job=%s; expected 1 and in_progress", count, got.Status)
	require.EqualValues(t, 1, count)
	require.Equal(t, models.JobStatusInProgress, got.Status)
}

func TestAuditRetentionPreservesNewerSameDateNativeSnapshots(t *testing.T) {
	setAuditTimeZone(t, time.UTC)
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	// Noon makes both snapshots share a UTC date irrespective of test time.
	boundary := time.Now().UTC().Add(-48 * time.Hour).Truncate(24 * time.Hour).Add(12 * time.Hour)
	retention := time.Since(boundary)
	for _, ts := range []time.Time{boundary.Add(-time.Hour), boundary.Add(time.Hour)} {
		_, err := db.writeDB.ExecContext(ctx, "INSERT INTO metrics_snapshots (timestamp,running_jobs,queued_jobs) VALUES (?,?,?)", ts.Format("2006-01-02 15:04:05"), 1, 0)
		require.NoError(t, err)
	}
	_, _, _, err := db.CleanupOldData(ctx, retention)
	require.NoError(t, err)
	var remaining int
	require.NoError(t, db.readDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM metrics_snapshots").Scan(&remaining))
	t.Logf("same UTC retention-date snapshots after cleanup=%d, expected 1", remaining)
	require.Equal(t, 1, remaining)
	var survivor string
	require.NoError(t, db.readDB.QueryRowContext(ctx, "SELECT timestamp FROM metrics_snapshots").Scan(&survivor))
	require.Equal(t, boundary.Add(time.Hour).Format("2006-01-02 15:04:05"), survivor, "the newer timestamp, not the old one, must survive")
}

func TestAuditSkippedJobHasNoMeasuredExecutionOrQueueDuration(t *testing.T) {
	setAuditTimeZone(t, time.UTC)
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	for i, skipped := range []bool{false, true} {
		job := newJob(int64(i+1), models.JobStatusCompleted)
		job.CreatedAt = now.Add(-3 * time.Minute)
		job.StartedAt = now.Add(-2 * time.Minute)
		job.CompletedAt = now.Add(-time.Minute)
		job.Conclusion = "success"
		if skipped {
			job.Conclusion = "skipped"
			job.StartedAt = job.CreatedAt
			job.CompletedAt = job.CreatedAt
		}
		_, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
	}
	m, _, err := db.GetMetricsSummary(ctx, time.Hour)
	require.NoError(t, err)
	labels, err := db.GetLabelDemandSummary(ctx, time.Hour, "")
	require.NoError(t, err)
	require.Len(t, labels, 1)
	t.Logf("duration averages with skipped: queue %.2f, run %.2f, label queue %.2f; expected each 60", m["avg_queue_time"], m["avg_run_time"], labels[0].AvgQueueSeconds)
	require.InDelta(t, 60.0, m["avg_queue_time"], 0.1)
	require.InDelta(t, 60.0, m["avg_run_time"], 0.1)
	require.InDelta(t, 60.0, labels[0].AvgQueueSeconds, 0.1)
	require.EqualValues(t, 2, labels[0].TotalJobs) // lifecycle volume still includes skipped
}
