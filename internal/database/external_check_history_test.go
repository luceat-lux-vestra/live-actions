package database

import (
	"context"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestExternalCheckHistory(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	until := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	from := until.Add(-time.Hour)
	start := from.Add(10 * time.Minute)
	end := start.Add(2 * time.Minute)
	badStart := end.Add(time.Minute)
	old := from.Add(-time.Second)

	add := func(repo, id int64, delivery, conclusion string, started, completed *time.Time, native bool) {
		t.Helper()
		event := checkObservationEvent(repo, id, "completed", "completed")
		event.CheckRun.StartedAt, event.CheckRun.CompletedAt = started, completed
		event.CheckRun.Conclusion = conclusion
		event.CheckRun.App = &models.CheckApp{ID: 88, Name: "Custom"}
		if native {
			event.CheckRun.App = &models.CheckApp{ID: 99, Slug: "github-actions"}
			event.CheckRun.App.Owner = &struct {
				Login string `json:"login"`
			}{Login: "github"}
		}
		_, err := db.StoreCheckRunObservation(ctx, event, delivery, until)
		require.NoError(t, err)
	}
	add(12, 1, "a", "success", &start, &end, false)
	add(12, 1, "a", "success", &start, &end, false)
	add(12, 1, "b", "success", &start, &end, false)
	add(12, 2, "a", "failure", &start, &end, false)
	add(12, 3, "a", "skipped", &start, &end, false)
	add(12, 4, "a", "success", nil, &end, false)
	add(12, 5, "a", "success", &badStart, &end, false)
	add(12, 6, "a", "success", &start, nil, false)
	add(12, 7, "a", "success", nil, &old, false)
	add(12, 8, "a", "success", nil, &until, false)
	add(12, 9, "a", "success", &start, &end, true)
	add(13, 1, "a", "success", &start, &end, false)
	add(12, 10, "a", "success", &start, &end, false)
	reopened := checkObservationEvent(12, 10, "created", "in_progress")
	reopened.CheckRun.StartedAt = &badStart
	_, err := db.StoreCheckRunObservation(ctx, reopened, "b", until)
	require.NoError(t, err)

	got, err := db.GetExternalCheckHistory(ctx, 12, 0, true, from, until, 5*time.Minute)
	require.NoError(t, err)
	require.EqualValues(t, 5, got.Completed)
	require.EqualValues(t, 1, got.Failed)
	require.EqualValues(t, 2, got.DurationSamples)
	require.NotNil(t, got.AvgDurationSeconds)
	require.Equal(t, 120.0, *got.AvgDurationSeconds)
	require.Len(t, got.Points, 12)
	require.EqualValues(t, 5, got.Points[2].Completed)
	require.EqualValues(t, 1, got.Points[2].Failed)
	require.Zero(t, got.Points[0].Completed)

	got, err = db.GetExternalCheckHistory(ctx, 0, 88, true, from, until, 5*time.Minute)
	require.NoError(t, err)
	require.EqualValues(t, 6, got.Completed)
	got, err = db.GetExternalCheckHistory(ctx, 0, 99, false, from, until, 5*time.Minute)
	require.NoError(t, err)
	require.EqualValues(t, 1, got.Completed)
	got, err = db.GetExternalCheckHistory(ctx, 99, 0, true, from, until, 5*time.Minute)
	require.NoError(t, err)
	require.Zero(t, got.Completed)
	require.Nil(t, got.AvgDurationSeconds)
	require.Len(t, got.Points, 12)
	_, err = db.GetExternalCheckHistory(ctx, 0, 0, true, from, until, time.Second)
	require.Error(t, err)
}

func TestExternalCheckHistoryScopeUsesChosenRepresentative(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	until := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	from := until.Add(-time.Hour)
	earlier, later := from.Add(time.Minute), from.Add(2*time.Minute)
	event := checkObservationEvent(12, 1, "completed", "completed")
	event.CheckRun.CompletedAt = &earlier
	event.CheckRun.App = &models.CheckApp{ID: 88}
	_, err := db.StoreCheckRunObservation(ctx, event, "earlier", until)
	require.NoError(t, err)
	event.CheckRun.CompletedAt = &later
	event.CheckRun.App = &models.CheckApp{ID: 99}
	_, err = db.StoreCheckRunObservation(ctx, event, "later", until)
	require.NoError(t, err)
	got, err := db.GetExternalCheckHistory(ctx, 12, 88, false, from, until, 5*time.Minute)
	require.NoError(t, err)
	require.Zero(t, got.Completed)
	got, err = db.GetExternalCheckHistory(ctx, 12, 99, false, from, until, 5*time.Minute)
	require.NoError(t, err)
	require.EqualValues(t, 1, got.Completed)
}

func TestExternalCheckHistoryDurationDoesNotSaturate(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	end := time.Date(2026, 12, 13, 0, 0, 0, 500000000, time.UTC)
	start := time.Date(1700, 1, 1, 0, 0, 0, 250000000, time.UTC)
	event := checkObservationEvent(12, 1, "completed", "completed")
	event.CheckRun.StartedAt, event.CheckRun.CompletedAt = &start, &end
	event.CheckRun.Conclusion = "success"
	_, err := db.StoreCheckRunObservation(ctx, event, "long-duration", end)
	require.NoError(t, err)
	from := end.Add(-time.Minute)
	got, err := db.GetExternalCheckHistory(ctx, 12, 0, false, from, end.Add(time.Minute), time.Minute)
	require.NoError(t, err)
	require.EqualValues(t, 1, got.DurationSamples)
	require.NotNil(t, got.AvgDurationSeconds)
	require.Equal(t, float64(end.Unix()-start.Unix())+0.25, *got.AvgDurationSeconds)
}
