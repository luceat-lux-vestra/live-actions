package database

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/gateixeira/live-actions/models"
)

// StoreWebhookEvent is the legacy spill helper. It cannot overwrite a
// delivery protected by an immutable admission receipt.
func (db *DBWrapper) StoreWebhookEvent(ctx context.Context, event *models.OrderedEvent) error {
	var err error
	maxRetries := 3

	var rawPayloadStr string
	if event.RawPayload != nil {
		rawPayloadStr = string(event.RawPayload)
	}

	status := "pending"
	if event.ProcessedAt != nil {
		status = "processed"
	}

	var processedAt interface{}
	if event.ProcessedAt != nil {
		processedAt = event.ProcessedAt.Format(time.RFC3339)
	}

	for range maxRetries {
		var result sql.Result
		result, err = db.writeDB.ExecContext(ctx,
			`INSERT INTO webhook_events (delivery_id, event_type, sequence_id, 
            github_timestamp, received_at, processed_at, raw_payload, status, ordering_key, status_priority) 
            SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            WHERE NOT EXISTS (SELECT 1 FROM webhook_admission_receipts WHERE delivery_id = ?)
            ON CONFLICT (delivery_id) DO UPDATE SET
                event_type = excluded.event_type,
                sequence_id = excluded.sequence_id,
                github_timestamp = excluded.github_timestamp,
                received_at = excluded.received_at,
                processed_at = excluded.processed_at,
                raw_payload = excluded.raw_payload,
                status = excluded.status,
                ordering_key = excluded.ordering_key,
                status_priority = excluded.status_priority,
                failure_reason = NULL,
                failed_payload_disposition = NULL`,
			event.Sequence.DeliveryID,
			event.EventType,
			event.Sequence.SequenceID,
			event.Sequence.Timestamp.Format(time.RFC3339),
			event.Sequence.ReceivedAt.Format(time.RFC3339Nano),
			processedAt,
			rawPayloadStr,
			status,
			event.OrderingKey,
			event.StatusPriority,
			event.Sequence.DeliveryID,
		)
		if err == nil {
			n, affectedErr := result.RowsAffected()
			if affectedErr != nil {
				return affectedErr
			}
			if n != 1 {
				return ErrAdmissionState
			}
			break
		}
		time.Sleep(time.Millisecond * 100)
	}

	return err
}

// StoreWebhookEvents inserts a batch of webhook events in a single
// transaction. This is significantly faster than calling StoreWebhookEvent
// per-event because SQLite's per-commit fsync cost is amortized across the
// whole batch. Conflicts on delivery_id are resolved by overwriting the
// existing legacy row, matching StoreWebhookEvent's UPSERT semantics.
// Admitted deliveries are immutable and reject this API.
//
// Returns nil for an empty input.
func (db *DBWrapper) StoreWebhookEvents(ctx context.Context, events []*models.OrderedEvent) error {
	if len(events) == 0 {
		return nil
	}

	tx, err := db.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin batch tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `INSERT INTO webhook_events (delivery_id, event_type, sequence_id,
            github_timestamp, received_at, processed_at, raw_payload, status, ordering_key, status_priority)
            SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            WHERE NOT EXISTS (SELECT 1 FROM webhook_admission_receipts WHERE delivery_id = ?)
            ON CONFLICT (delivery_id) DO UPDATE SET
                event_type = excluded.event_type,
                sequence_id = excluded.sequence_id,
                github_timestamp = excluded.github_timestamp,
                received_at = excluded.received_at,
                processed_at = excluded.processed_at,
                raw_payload = excluded.raw_payload,
                status = excluded.status,
                ordering_key = excluded.ordering_key,
                status_priority = excluded.status_priority,
                failure_reason = NULL,
                failed_payload_disposition = NULL`)
	if err != nil {
		return fmt.Errorf("failed to prepare batch insert: %w", err)
	}
	defer stmt.Close()

	for _, event := range events {
		if event == nil {
			continue
		}

		var rawPayloadStr string
		if event.RawPayload != nil {
			rawPayloadStr = string(event.RawPayload)
		}

		status := "pending"
		if event.ProcessedAt != nil {
			status = "processed"
		}

		var processedAt interface{}
		if event.ProcessedAt != nil {
			processedAt = event.ProcessedAt.Format(time.RFC3339)
		}

		result, err := stmt.ExecContext(ctx,
			event.Sequence.DeliveryID,
			event.EventType,
			event.Sequence.SequenceID,
			event.Sequence.Timestamp.Format(time.RFC3339),
			event.Sequence.ReceivedAt.Format(time.RFC3339Nano),
			processedAt,
			rawPayloadStr,
			status,
			event.OrderingKey,
			event.StatusPriority,
			event.Sequence.DeliveryID,
		)
		if err != nil {
			return fmt.Errorf("failed to exec batch insert (delivery_id=%s): %w", event.Sequence.DeliveryID, err)
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrAdmissionState
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit batch insert: %w", err)
	}
	return nil
}

// Both replay paths use the same eligibility rule and the same clock value.
// The uncorrelated guard avoids per-key lookups when no retry is deferred.
// The indexed lookup is limited to pending deferred rows of the same key
// and event type; an earlier row blocks only according to native order.
const pendingReplayEligibility = `
          AND retry_after_ms <= ?1
          AND (event_type NOT IN ('workflow_job', 'workflow_run')
            OR NOT EXISTS (
              SELECT 1 FROM webhook_events
              WHERE status = 'pending' AND retry_after_ms > ?1
            )
            OR NOT EXISTS (
              SELECT 1 FROM webhook_events AS earlier INDEXED BY idx_webhook_events_pending_key_retry
              WHERE earlier.status = 'pending'
                AND earlier.ordering_key = webhook_events.ordering_key
                AND earlier.event_type = webhook_events.event_type
                AND earlier.retry_after_ms > ?1
                AND (earlier.github_timestamp, earlier.status_priority, earlier.delivery_id)
                    < (webhook_events.github_timestamp, webhook_events.status_priority, webhook_events.delivery_id)
            ))`

const pendingEventsGroupedQuery = `
        SELECT delivery_id, event_type, sequence_id, github_timestamp, received_at,
               processed_at, raw_payload, ordering_key, status_priority
        FROM webhook_events
        WHERE status = 'pending'` + pendingReplayEligibility + `
        ORDER BY github_timestamp ASC, ordering_key ASC, status_priority ASC, delivery_id ASC
        LIMIT ?2`

func (db *DBWrapper) GetPendingEventsGrouped(ctx context.Context, limit int) ([]*models.OrderedEvent, error) {
	now := time.Now().UnixMilli()
	rows, err := db.readDB.QueryContext(ctx, pendingEventsGroupedQuery, now, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to query pending events: %w", err)
	}
	defer rows.Close()

	var events []*models.OrderedEvent
	for rows.Next() {
		var event models.OrderedEvent
		var rawPayload sql.NullString
		var timestampStr, receivedAtStr string
		var processedAt sql.NullString

		err := rows.Scan(
			&event.Sequence.DeliveryID,
			&event.EventType,
			&event.Sequence.SequenceID,
			&timestampStr,
			&receivedAtStr,
			&processedAt,
			&rawPayload,
			&event.OrderingKey,
			&event.StatusPriority,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}

		event.Sequence.EventID = event.Sequence.DeliveryID
		event.Sequence.Timestamp = parseTime(timestampStr)
		event.Sequence.ReceivedAt = parseTime(receivedAtStr)
		if processedAt.Valid {
			t := parseTime(processedAt.String)
			event.ProcessedAt = &t
		}
		if rawPayload.Valid {
			event.RawPayload = []byte(rawPayload.String)
		}
		event.Persisted = true

		events = append(events, &event)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return events, nil
}

// The age-specific replay path must bound the received-time range even
// when the ordering or retry index looks cheaper to SQLite. This may sort
// eligible rows; the grouped replay path retains its separate query plan.
const pendingEventsByAgeQuery = `
        SELECT delivery_id, event_type, sequence_id, github_timestamp, received_at,
               processed_at, raw_payload, ordering_key, status_priority
        FROM webhook_events INDEXED BY idx_webhook_events_status_received_jd
        WHERE status = 'pending' AND julianday(received_at) <= julianday(?2)` + pendingReplayEligibility + `
        ORDER BY github_timestamp ASC, ordering_key ASC, status_priority ASC, delivery_id ASC
        LIMIT ?3`

func (db *DBWrapper) GetPendingEventsByAge(ctx context.Context, maxAge time.Duration, limit int) ([]*models.OrderedEvent, error) {
	cutoff := time.Now().Add(-maxAge).Format(time.RFC3339Nano)

	now := time.Now().UnixMilli()
	rows, err := db.readDB.QueryContext(ctx, pendingEventsByAgeQuery, now, cutoff, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to query pending events by age: %w", err)
	}
	defer rows.Close()

	var events []*models.OrderedEvent
	for rows.Next() {
		var event models.OrderedEvent
		var rawPayload sql.NullString
		var processedAt sql.NullString
		var timestampStr, receivedAtStr string

		err := rows.Scan(
			&event.Sequence.DeliveryID,
			&event.EventType,
			&event.Sequence.SequenceID,
			&timestampStr,
			&receivedAtStr,
			&processedAt,
			&rawPayload,
			&event.OrderingKey,
			&event.StatusPriority,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}

		event.Sequence.EventID = event.Sequence.DeliveryID
		event.Sequence.Timestamp = parseTime(timestampStr)
		event.Sequence.ReceivedAt = parseTime(receivedAtStr)
		if processedAt.Valid {
			t := parseTime(processedAt.String)
			event.ProcessedAt = &t
		}
		if rawPayload.Valid {
			event.RawPayload = []byte(rawPayload.String)
		}
		event.Persisted = true

		events = append(events, &event)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return events, nil
}

func (db *DBWrapper) MarkEventProcessed(ctx context.Context, deliveryID string) error {
	return db.finishWebhookEvent(ctx, deliveryID, AdmissionProcessed, "")
}

func (db *DBWrapper) MarkEventFailed(ctx context.Context, deliveryID string, reason WebhookFailureReason) error {
	return db.finishWebhookEvent(ctx, deliveryID, AdmissionFailed, reason)
}

// DeferEventRetry keeps the original delivery and native timestamps intact.
// The persisted eligibility time also prevents shutdown/restart retry loops.
func (db *DBWrapper) DeferEventRetry(ctx context.Context, deliveryID string, retryAt time.Time) error {
	_, err := db.writeDB.ExecContext(ctx,
		"UPDATE webhook_events SET retry_after_ms = MAX(retry_after_ms, ?) WHERE delivery_id = ? AND status = 'pending'",
		retryAt.UnixMilli(), deliveryID)
	if err != nil {
		return fmt.Errorf("failed to defer webhook retry: %w", err)
	}
	return nil
}
