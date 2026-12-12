package database

import (
	"context"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestSummarizeExternalChecks(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	cutoff := now.Add(-time.Hour)
	fresh := now.Add(-time.Minute)
	old := now.Add(-2 * time.Hour)

	add := func(repo, id int64, status, delivery string, at *time.Time, native bool) {
		t.Helper()
		action := "created"
		if status == "completed" {
			action = "completed"
		}
		event := checkObservationEvent(repo, id, action, status)
		event.CheckRun.App = &models.CheckApp{ID: 88, Slug: "arbitrary-provider"}
		if native {
			event.CheckRun.App = &models.CheckApp{ID: 99, Slug: "github-actions"}
			event.CheckRun.App.Owner = &struct {
				Login string `json:"login"`
			}{Login: "github"}
		}
		if status == "completed" {
			event.CheckRun.CompletedAt = at
			event.CheckRun.Conclusion = "success"
		} else {
			event.CheckRun.StartedAt = at
		}
		_, err := db.StoreCheckRunObservation(ctx, event, delivery, now)
		require.NoError(t, err)
	}
	add(12, 1, "in_progress", "a", &fresh, false)
	add(12, 1, "in_progress", "a", &fresh, false)
	add(12, 2, "queued", "b", nil, false)
	add(12, 3, "in_progress", "c", &old, false)
	add(12, 4, "in_progress", "d", nil, false)
	add(12, 5, "completed", "e", &now, false)
	add(12, 5, "queued", "f", nil, false)
	add(12, 6, "in_progress", "g", &fresh, true)
	add(13, 1, "in_progress", "h", &fresh, false)
	add(12, 7, "in_progress", "i", &fresh, false)
	add(12, 7, "queued", "j", &fresh, false)
	add(12, 8, "new-native-status", "k", &fresh, false)

	got, err := db.SummarizeExternalChecks(ctx, 12, 0, true, cutoff)
	require.NoError(t, err)
	require.Equal(t, ExternalCheckSummary{Running: 1, Pending: 1, Stale: 1, Unknown: 3, Completed: 1}, got)
	got, err = db.SummarizeExternalChecks(ctx, 0, 0, false, cutoff)
	require.NoError(t, err)
	require.Equal(t, ExternalCheckSummary{Running: 3, Pending: 1, Stale: 1, Unknown: 3, Completed: 1}, got)
	got, err = db.SummarizeExternalChecks(ctx, 0, 99, true, cutoff)
	require.NoError(t, err)
	require.Equal(t, ExternalCheckSummary{}, got)
	running, queued, err := db.GetCurrentJobCounts(ctx)
	require.NoError(t, err)
	require.Zero(t, running)
	require.Zero(t, queued)
}
