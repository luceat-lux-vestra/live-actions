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

	_, err = db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusInProgress), time.Now())
	require.NoError(t, err)
	summary, observation, err := db.GetMetricsSummary(ctx, time.Hour)
	require.NoError(t, err)
	require.Equal(t, float64(1), summary["running_jobs"])
	require.Equal(t, first.Epoch, observation.Epoch)
	require.Equal(t, 1, observation.RunningJobs)
	require.Greater(t, observation.Revision, first.Revision)

	_, err = db.AddOrUpdateJob(ctx, newJob(1, models.JobStatusCompleted), time.Now())
	require.NoError(t, err)
	last, err := db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, first.Epoch, last.Epoch)
	require.Greater(t, last.Revision, observation.Revision)
	require.Zero(t, last.RunningJobs)
	require.Zero(t, last.QueuedJobs)
}
