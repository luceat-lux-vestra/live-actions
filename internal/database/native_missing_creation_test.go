package database

import (
	"context"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

// A native event with missing creation evidence is persisted as Go's zero
// sentinel because the created_at column is NOT NULL. The sentinel must not
// become a multi-century queue observation; valid execution evidence is still
// counted separately and the original row remains available for history.
func TestNativeMissingCreationDoesNotInventQueueDuration(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	for _, id := range []int64{1, 2} {
		job := newJob(id, models.JobStatusCompleted)
		job.CreatedAt, job.StartedAt, job.CompletedAt = now.Add(-2*time.Minute), now.Add(-time.Minute), now
		job.Conclusion = "success"
		if id == 2 {
			job.CreatedAt = time.Time{}
			job.StartedAt = now.Add(-3 * time.Minute)
		}
		_, err := db.AddOrUpdateJob(ctx, job, now)
		require.NoError(t, err)
	}
	m, _, err := db.GetMetricsSummary(ctx, time.Hour)
	require.NoError(t, err)
	require.InDelta(t, 60, m["avg_queue_time"], .1)
	require.InDelta(t, 120, m["avg_run_time"], .1)
	got, err := db.GetWorkflowJobByID(ctx, 2)
	require.NoError(t, err)
	require.True(t, got.CreatedAt.IsZero(), "missing evidence is not rewritten or invented")
}
