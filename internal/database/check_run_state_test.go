package database

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCheckRunStateUsesNativeTimeRatherThanReceiptOrder(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	started := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	completed := started.Add(time.Minute)
	done := checkObservationEvent(12, 41, "completed", "completed")
	done.CheckRun.StartedAt = &started
	done.CheckRun.CompletedAt = &completed
	done.CheckRun.Conclusion = "success"
	created := checkObservationEvent(12, 41, "created", "in_progress")
	created.CheckRun.StartedAt = &started

	_, err := db.StoreCheckRunObservation(ctx, done, "completed", completed)
	require.NoError(t, err)
	_, err = db.StoreCheckRunObservation(ctx, created, "late-created", completed.Add(time.Minute))
	require.NoError(t, err)

	state, err := db.GetCheckRunState(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, "completed", state.Observation.Event.CheckRun.Status)
	require.Equal(t, "success", state.Observation.Event.CheckRun.Conclusion)
	require.Equal(t, completed.Add(time.Minute), state.LastReceivedAt)
	require.False(t, state.OrderingUncertain)

	// A later native start may indicate same-ID reuse. Do not permanently
	// pin the check to a terminal state as the workflow-run logic does.
	reopenedAt := completed.Add(2 * time.Minute)
	created.CheckRun.StartedAt = &reopenedAt
	_, err = db.StoreCheckRunObservation(ctx, created, "reopened", reopenedAt)
	require.NoError(t, err)
	state, err = db.GetCheckRunState(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, "in_progress", state.Observation.Event.CheckRun.Status)
	require.False(t, state.OrderingUncertain)
}

func TestCheckRunStateReportsUncertainOrdering(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	done := checkObservationEvent(12, 41, "completed", "completed")
	done.CheckRun.CompletedAt = &now
	done.CheckRun.Conclusion = "success"
	queued := checkObservationEvent(12, 41, "created", "queued")
	_, err := db.StoreCheckRunObservation(ctx, done, "done", now)
	require.NoError(t, err)
	_, err = db.StoreCheckRunObservation(ctx, queued, "queued", now.Add(time.Minute))
	require.NoError(t, err)

	state, err := db.GetCheckRunState(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, "completed", state.Observation.Event.CheckRun.Status)
	require.True(t, state.OrderingUncertain)

	// A conflicting completion at the same native timestamp is not silently
	// represented as a reliable current conclusion.
	done.CheckRun.Conclusion = "failure"
	_, err = db.StoreCheckRunObservation(ctx, done, "conflict", now.Add(2*time.Minute))
	require.NoError(t, err)
	state, err = db.GetCheckRunState(ctx, 12, 41)
	require.NoError(t, err)
	require.True(t, state.OrderingUncertain)

	_, err = db.GetCheckRunState(ctx, 13, 41)
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func TestCheckRunStateWithoutTimestampsIsDeterministic(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	created := checkObservationEvent(12, 41, "created", "queued")
	done := checkObservationEvent(12, 41, "completed", "completed")
	done.CheckRun.Conclusion = "neutral"
	_, err := db.StoreCheckRunObservation(ctx, done, "a", now)
	require.NoError(t, err)
	_, err = db.StoreCheckRunObservation(ctx, created, "z", now.Add(time.Minute))
	require.NoError(t, err)
	state, err := db.GetCheckRunState(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, "completed", state.Observation.Event.CheckRun.Status)
	require.True(t, state.OrderingUncertain)
	require.Nil(t, state.Observation.Event.CheckRun.CompletedAt)
}

func TestCheckRunRetentionPreservesWholeRecentIdentities(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	old := now.Add(-48 * time.Hour)
	for _, id := range []int64{41, 42} {
		event := checkObservationEvent(12, id, "completed", "completed")
		event.CheckRun.CompletedAt = &old
		event.CheckRun.Conclusion = "success"
		_, err := db.StoreCheckRunObservation(ctx, event, "old", old)
		require.NoError(t, err)
	}
	// A delayed creation of a recently observed identity must not cause
	// cleanup to remove the only completion evidence.
	created := checkObservationEvent(12, 42, "created", "queued")
	_, err := db.StoreCheckRunObservation(ctx, created, "recent", now)
	require.NoError(t, err)
	_, _, _, err = db.CleanupOldData(ctx, 24*time.Hour)
	require.NoError(t, err)

	_, err = db.GetCheckRunState(ctx, 12, 41)
	require.ErrorIs(t, err, sql.ErrNoRows)
	state, err := db.GetCheckRunState(ctx, 12, 42)
	require.NoError(t, err)
	require.Equal(t, "completed", state.Observation.Event.CheckRun.Status)
	history, err := db.ListCheckRunObservations(ctx, 12, 42, 0, 10)
	require.NoError(t, err)
	require.Len(t, history, 2)
}
