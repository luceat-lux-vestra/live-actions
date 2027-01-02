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
	require.Len(t, got.Active, 6)
	require.Equal(t, "running", got.Active[0].Category)
	require.Equal(t, int64(1), got.Active[0].CheckRunID)
	require.Equal(t, "pending", got.Active[1].Category)
	got.Active = nil
	require.Equal(t, ExternalCheckSummary{Running: 1, Pending: 1, Stale: 1, Unknown: 3, Completed: 1}, got)
	got, err = db.SummarizeExternalChecks(ctx, 0, 0, false, cutoff)
	require.NoError(t, err)
	require.Len(t, got.Active, 8)
	got.Active = nil
	require.Equal(t, ExternalCheckSummary{Running: 3, Pending: 1, Stale: 1, Unknown: 3, Completed: 1}, got)
	got, err = db.SummarizeExternalChecks(ctx, 0, 99, true, cutoff)
	require.NoError(t, err)
	require.Empty(t, got.Active)
	got.Active = nil
	require.Equal(t, ExternalCheckSummary{}, got)
	running, queued, err := db.GetCurrentJobCounts(ctx)
	require.NoError(t, err)
	require.Zero(t, running)
	require.Zero(t, queued)
}

func TestExternalCheckSummaryUndatedRedeliveryAndBoundedPreview(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	cutoff := now.Add(-time.Hour)
	event := checkObservationEvent(12, 1, "created", "queued")
	_, err := db.StoreCheckRunObservation(ctx, event, "a", now.Add(-2*time.Hour))
	require.NoError(t, err)
	_, err = db.StoreCheckRunObservation(ctx, event, "z", now)
	require.NoError(t, err)
	for id := int64(2); id <= 30; id++ {
		_, err := db.StoreCheckRunObservation(ctx, checkObservationEvent(12, id, "created", "queued"), "a", now)
		require.NoError(t, err)
	}
	got, err := db.SummarizeExternalChecks(ctx, 0, 0, false, cutoff)
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Stale)
	require.Equal(t, int64(29), got.Pending)
	require.Len(t, got.Active, externalActivePreviewLimit)
	for _, check := range got.Active {
		require.Equal(t, "pending", check.Category)
	}
}

func TestExternalCheckSummaryProviderLabelFallback(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	event := checkObservationEvent(12, 41, "created", "queued")
	event.CheckRun.App = &models.CheckApp{ID: 88}
	_, err := db.StoreCheckRunObservation(ctx, event, "known", now)
	require.NoError(t, err)
	got, err := db.SummarizeExternalChecks(ctx, 12, 88, false, now.Add(-time.Hour))
	require.NoError(t, err)
	require.Len(t, got.Active, 1)
	require.Equal(t, "App #88", got.Active[0].Provider)
}
