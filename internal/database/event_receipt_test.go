package database

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestExternalChecksSpillPreservesReceiptTime(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	receipt := time.Now().Add(-time.Hour).Truncate(time.Second).Add(900123456 * time.Nanosecond)
	for _, delivery := range []string{"single", "batch"} {
		event := &models.OrderedEvent{
			Sequence: models.EventSequence{
				DeliveryID: delivery, Timestamp: receipt, ReceivedAt: receipt,
			},
			EventType: "check_run", RawPayload: []byte("{}"), OrderingKey: "check_run_12_41",
		}
		if delivery == "single" {
			require.NoError(t, db.StoreWebhookEvent(ctx, event))
		} else {
			require.NoError(t, db.StoreWebhookEvents(ctx, []*models.OrderedEvent{event}))
		}
	}
	for _, read := range []func() ([]*models.OrderedEvent, error){
		func() ([]*models.OrderedEvent, error) { return db.GetPendingEventsGrouped(ctx, 10) },
		func() ([]*models.OrderedEvent, error) { return db.GetPendingEventsByAge(ctx, time.Minute, 10) },
	} {
		events, err := read()
		require.NoError(t, err)
		require.Len(t, events, 2)
		for _, event := range events {
			require.True(t, receipt.Equal(event.Sequence.ReceivedAt))
		}
	}
}

func TestDeferredWorkflowReplayPreservesKeyOrder(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	receipt := time.Now().Add(-time.Hour)
	for _, tc := range []struct {
		id, key string
		priority int
	}{
		{"queued", "job_1", 1},
		{"completed", "job_1", 3},
		{"unrelated", "job_2", 3},
	} {
		ev := &models.OrderedEvent{
			Sequence: models.EventSequence{DeliveryID: tc.id, Timestamp: receipt, ReceivedAt: receipt},
			EventType: "workflow_job", RawPayload: []byte("{}"), OrderingKey: tc.key, StatusPriority: tc.priority,
		}
		require.NoError(t, db.StoreWebhookEvent(ctx, ev))
	}
	require.NoError(t, db.DeferEventRetry(ctx, "queued", time.Now().Add(time.Hour)))
	for _, read := range []func() ([]*models.OrderedEvent, error){
		func() ([]*models.OrderedEvent, error) { return db.GetPendingEventsGrouped(ctx, 10) },
		func() ([]*models.OrderedEvent, error) { return db.GetPendingEventsByAge(ctx, time.Minute, 10) },
	} {
		events, err := read()
		require.NoError(t, err)
		require.Len(t, events, 1)
		require.Equal(t, "unrelated", events[0].Sequence.DeliveryID)
	}
	require.NoError(t, db.MarkEventProcessed(ctx, "queued"))
	events, err := db.GetPendingEventsGrouped(ctx, 10)
	require.NoError(t, err)
	require.Len(t, events, 2)
	require.Equal(t, "completed", events[0].Sequence.DeliveryID)
}

func TestPendingEventsByAgeUsesIndexedNormalizedRange(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now()
	rows, err := db.readDB.QueryContext(ctx, "EXPLAIN QUERY PLAN "+pendingEventsByAgeQuery,
		now.UnixMilli(), now.Add(-time.Minute).Format(time.RFC3339Nano), now.UnixMilli(), 10)
	require.NoError(t, err)
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
		plan = append(plan, detail)
	}
	require.NoError(t, rows.Err())
	require.Regexp(t, `SEARCH .*USING INDEX idx_webhook_events_status_received_jd \(status=\? AND <expr><=\?\)|SEARCH .*USING INDEX idx_webhook_events_status_received_jd \(status=\? AND <expr><\?\)`, strings.Join(plan, "\n"))
}
