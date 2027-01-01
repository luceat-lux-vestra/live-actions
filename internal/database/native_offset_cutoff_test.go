package database

import (
	"context"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

// Existing databases may contain pre-normalization timestamp strings.
// Seed those exact legacy rows explicitly rather than bypassing the new
// write contract in production code.
func seedLegacyOffsetJob(ctx context.Context, t *testing.T, db *DBWrapper, job models.WorkflowJob, now time.Time) {
	t.Helper()
	_, err := db.AddOrUpdateJob(ctx, job, now)
	require.NoError(t, err)
	legacyNullable := func(ts time.Time) any {
		if ts.IsZero() {
			return nil
		}
		return ts.Format(time.RFC3339)
	}
	_, err = db.writeDB.ExecContext(ctx, "UPDATE workflow_jobs SET created_at=?, started_at=?, completed_at=? WHERE id=?",
		job.CreatedAt.Format(time.RFC3339), legacyNullable(job.StartedAt), legacyNullable(job.CompletedAt), job.ID)
	require.NoError(t, err)
}

// Stored RFC3339 timestamps can carry offsets. The text ordering of an
// instant is not chronological under mixed offsets or compared with UTC.
func TestNativeAuditAnalyticsUsesInstantNotWallTime(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	recent := newJob(1, models.JobStatusCompleted)
	recent.CreatedAt = now.Add(-3 * time.Minute).In(time.FixedZone("West", -7*3600))
	recent.StartedAt = recent.CreatedAt.Add(time.Minute)
	recent.CompletedAt = recent.StartedAt.Add(time.Minute)
	recent.Conclusion = "failure"
	recent.Labels = []string{"recent"}
	old := newJob(2, models.JobStatusCompleted)
	old.CreatedAt = now.Add(-4 * time.Hour).In(time.FixedZone("East", 9*3600))
	old.StartedAt = old.CreatedAt.Add(20 * time.Minute)
	old.CompletedAt = old.StartedAt.Add(30 * time.Minute)
	old.Conclusion = "success"
	old.Labels = []string{"old"}
	for _, job := range []models.WorkflowJob{recent, old} {
		seedLegacyOffsetJob(ctx, t, db, job, now)
	}
	wrapper := db
	var recentStored, oldStored string
	require.NoError(t, wrapper.readDB.QueryRowContext(ctx, "SELECT created_at FROM workflow_jobs WHERE id=1").Scan(&recentStored))
	require.NoError(t, wrapper.readDB.QueryRowContext(ctx, "SELECT created_at FROM workflow_jobs WHERE id=2").Scan(&oldStored))
	t.Logf("legacy stored RFC3339 timestamps recent=%s old=%s cutoff=%s", recentStored, oldStored, now.Add(-time.Hour).Format(time.RFC3339))
	require.Contains(t, recentStored, "-07:00")
	require.Contains(t, oldStored, "+09:00")
	m, _, err := db.GetMetricsSummary(ctx, time.Hour)
	require.NoError(t, err)
	f, err := db.GetFailureAnalytics(ctx, time.Hour, "")
	require.NoError(t, err)
	ft, err := db.GetFailureTrend(ctx, time.Hour, "")
	require.NoError(t, err)
	labels, err := db.GetLabelDemandSummary(ctx, time.Hour, "")
	require.NoError(t, err)
	lt, err := db.GetLabelDemandTrend(ctx, time.Hour, "")
	require.NoError(t, err)
	t.Logf("actual queue=%v runtime=%v completed=%d failed=%d failure trend=%+v labels=%+v labels trend=%+v", m["avg_queue_time"], m["avg_run_time"], f.TotalCompleted, f.TotalFailed, ft, labels, lt)
	require.InDelta(t, 60, m["avg_queue_time"], .1)
	require.InDelta(t, 60, m["avg_run_time"], .1)
	require.EqualValues(t, 1, f.TotalCompleted)
	require.EqualValues(t, 1, f.TotalFailed)
	require.Len(t, ft, 1)
	require.EqualValues(t, 1, ft[0].Failures)
	require.Len(t, labels, 1)
	require.Equal(t, "recent", labels[0].Label)
	require.Len(t, lt, 1)
	require.Equal(t, "recent", lt[0].Label)
}

func TestNativeAuditStaleCleanupUsesInstantNotWallTime(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	recent := newJob(1, models.JobStatusInProgress)
	recent.CreatedAt = now.Add(-3 * time.Minute).In(time.FixedZone("West", -7*3600))
	recent.StartedAt = recent.CreatedAt.Add(time.Minute)
	old := newJob(2, models.JobStatusInProgress)
	old.CreatedAt = now.Add(-4 * time.Hour).In(time.FixedZone("East", 9*3600))
	old.StartedAt = old.CreatedAt.Add(time.Minute)
	for _, job := range []models.WorkflowJob{recent, old} {
		seedLegacyOffsetJob(ctx, t, db, job, now)
	}
	count, err := db.CleanupStaleJobs(ctx, time.Hour)
	require.NoError(t, err)
	young, err := db.GetWorkflowJobByID(ctx, recent.ID)
	require.NoError(t, err)
	stale, err := db.GetWorkflowJobByID(ctx, old.ID)
	require.NoError(t, err)
	t.Logf("actual marked %d, recently active job=%s, old job=%s", count, young.Status, stale.Status)
	require.EqualValues(t, 1, count)
	require.Equal(t, models.JobStatusInProgress, young.Status)
	require.Equal(t, models.JobStatusStale, stale.Status)
}

// A 26-hour coarse textual lower bound must never drop an instant at or
// after the exact UTC cutoff. Exercise the extreme numeric offsets that
// SQLite julianday supports, plus actual provider/local UTC representations.
// An exact earlier instant may survive the prefilter but never the authority.
func TestNativeAuditCoarseCutoffPreservesInclusiveOffsetBoundary(t *testing.T) {
	setAuditTimeZone(t, time.FixedZone("AuditKST", 9*3600))
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	coarse, exact := nativeJobTimeCutoffs(time.Hour)
	coarseTime, err := time.Parse(time.RFC3339, coarse)
	require.NoError(t, err)
	exactTime, err := time.Parse(time.RFC3339, exact)
	require.NoError(t, err)
	require.Equal(t, 26*time.Hour, exactTime.Sub(coarseTime))
	for _, offset := range []int{-14*3600 - 59*60, -12 * 3600, -7 * 3600, 0, 5*3600 + 45*60, 9 * 3600, 14*3600 + 59*60} {
		loc := time.FixedZone("AuditOffset", offset)
		for _, sec := range []int{-1, 0, 1} {
			stored := exactTime.Add(time.Duration(sec) * time.Second).In(loc).Format(time.RFC3339)
			var prefixOK, instantOK int
			require.NoError(t, db.readDB.QueryRowContext(ctx,
				"SELECT ? >= ?, julianday(?) >= julianday(?)", stored, coarse, stored, exact).Scan(&prefixOK, &instantOK))
			require.Equal(t, 1, prefixOK, "coarse guard must retain range candidate %s", stored)
			wanted := 0
			if sec >= 0 {
				wanted = 1
			}
			require.Equal(t, wanted, instantOK, "exact inclusive boundary for %s", stored)
		}
	}
	// Legacy SQLite UTC representation with a space separator (not a
	// provider RFC3339 timestamp) remains safe under the wide prefilter.
	stored := exactTime.UTC().Format("2006-01-02 15:04:05")
	var prefixOK, instantOK int
	require.NoError(t, db.readDB.QueryRowContext(ctx, "SELECT ? >= ?, julianday(?) >= julianday(?)", stored, coarse, stored, exact).Scan(&prefixOK, &instantOK))
	require.Equal(t, 1, prefixOK)
	require.Equal(t, 1, instantOK)
}
