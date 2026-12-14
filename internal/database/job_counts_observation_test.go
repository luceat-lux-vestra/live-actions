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
	require.Equal(t, JobCountsEpoch(), first.Epoch)
	require.Positive(t, first.Revision)

	_, err = db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusInProgress), time.Now())
	require.NoError(t, err)
	summary, err := db.GetMetricsSummary(ctx, time.Hour)
	require.NoError(t, err)
	require.Equal(t, float64(1), summary["running_jobs"])
	require.Greater(t, int64(summary["job_counts_revision"]), first.Revision)

	_, err = db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusCompleted), time.Now())
	require.NoError(t, err)
	last, err := db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, first.Epoch, last.Epoch)
	require.Greater(t, last.Revision, int64(summary["job_counts_revision"]))
	require.Zero(t, last.RunningJobs)
	require.Zero(t, last.QueuedJobs)
}
