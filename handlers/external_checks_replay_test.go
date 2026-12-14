package handlers

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/internal/services"
	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestExternalChecksTransientReplayRemainsPending(t *testing.T) {
	_, _ = setupWebhookTest()
	w, r, err := database.InitDB(filepath.Join(t.TempDir(), "replay.db"))
	require.NoError(t, err)
	defer w.Close()
	defer r.Close()
	db := database.NewDBWrapper(w, r)
	store := &checkStoreStub{err: context.DeadlineExceeded}
	handler := NewCheckRunHandler(store)
	handler.notify = func() {}
	h := &WebhookHandler{db: db, handlers: map[string]EventHandler{"check_run": handler}}
	ctx := context.Background()
	receipt := time.Now().Add(-time.Hour).Truncate(time.Second).Add(900 * time.Millisecond)
	event := &models.OrderedEvent{
		Sequence: models.EventSequence{
			DeliveryID: "retry", ReceivedAt: receipt, Timestamp: receipt,
		},
		EventType: "check_run", RawPayload: []byte(checkRunCreatedPayload),
		OrderingKey: "check_run_12_41",
	}
	require.NoError(t, db.StoreWebhookEvent(ctx, event))
	events, err := db.GetPendingEventsGrouped(ctx, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.ErrorIs(t, h.processOrderedEvent(events[0]), context.DeadlineExceeded)
	events, err = db.GetPendingEventsGrouped(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, events)
	events, err = db.GetPendingEventsByAge(ctx, time.Minute, 10)
	require.NoError(t, err)
	require.Empty(t, events)

	// A newer event must remain eligible even when the oldest delivery fails.
	newer := *event
	newer.Sequence.DeliveryID = "newer"
	newer.Sequence.Timestamp = receipt.Add(time.Minute)
	require.NoError(t, db.StoreWebhookEvent(ctx, &newer))
	events, err = db.GetPendingEventsByAge(ctx, time.Minute, 1)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, "newer", events[0].Sequence.DeliveryID)
	require.NoError(t, db.MarkEventProcessed(ctx, "newer"))

	// Advance retry eligibility without sleeping, preserving receipt time.
	_, err = w.ExecContext(ctx, "UPDATE webhook_events SET retry_after_ms = 0 WHERE delivery_id = ?", "retry")
	require.NoError(t, err)
	events, err = db.GetPendingEventsGrouped(ctx, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.True(t, receipt.Equal(events[0].Sequence.ReceivedAt))

	store.err = nil
	store.inserted = true
	require.NoError(t, h.processOrderedEvent(events[0]))
	events, err = db.GetPendingEventsGrouped(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, events)

	event.Sequence.DeliveryID = "permanent"
	event.RawPayload = []byte("{}")
	require.NoError(t, db.StoreWebhookEvent(ctx, event))
	events, err = db.GetPendingEventsGrouped(ctx, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.ErrorIs(t, h.processOrderedEvent(events[0]), services.ErrPermanent)
	var status string
	require.NoError(t, r.QueryRowContext(ctx, "SELECT status FROM webhook_events WHERE delivery_id = ?", "permanent").Scan(&status))
	require.Equal(t, "failed", status)
	events, err = db.GetPendingEventsGrouped(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, events)
}

func TestReplayCompletionTimeoutReservesRetryBudget(t *testing.T) {
	_, _ = setupWebhookTest()
	db := new(database.MockDatabase)
	h := &WebhookHandler{db: db}
	event := &models.OrderedEvent{Sequence: models.EventSequence{DeliveryID: "retry"}, Persisted: true}
	parent, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	parentDeadline, _ := parent.Deadline()
	var markCtx context.Context
	var markDeadline time.Time
	db.On("MarkEventProcessed", mock.Anything, "retry").Run(func(args mock.Arguments) {
		markCtx = args.Get(0).(context.Context)
		var ok bool
		markDeadline, ok = markCtx.Deadline()
		require.True(t, ok)
		require.True(t, markDeadline.Before(parentDeadline))
	}).Return(context.DeadlineExceeded).Once()
	db.On("DeferEventRetry", mock.Anything, "retry", mock.Anything).Run(func(args mock.Arguments) {
		retryCtx := args.Get(0).(context.Context)
		require.ErrorIs(t, markCtx.Err(), context.Canceled)
		require.NoError(t, retryCtx.Err())
		retryDeadline, ok := retryCtx.Deadline()
		require.True(t, ok)
		require.True(t, retryDeadline.After(markDeadline))
		require.False(t, retryDeadline.After(parentDeadline))
		retryAt := args.Get(2).(time.Time)
		require.True(t, retryAt.After(time.Now()))
	}).Return(nil).Once()

	require.ErrorIs(t, h.recordReplaySuccess(parent, event), context.DeadlineExceeded)
	db.AssertExpectations(t)
}
