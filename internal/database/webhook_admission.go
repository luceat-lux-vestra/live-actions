package database

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/gateixeira/live-actions/models"
)

// AdmissionOutcome describes the recorded state, not a claim that a
// workflow state changed. Processed means successful processing, including
// an idempotent no-change replay.
type AdmissionOutcome string

const (
	AdmissionNew       AdmissionOutcome = "new"
	AdmissionPending   AdmissionOutcome = "pending"
	AdmissionProcessed AdmissionOutcome = "processed"
	AdmissionFailed    AdmissionOutcome = "failed"
	AdmissionConflict  AdmissionOutcome = "conflict"
	// Bound pending replay payloads, not the physical SQLite file.
	// Managed failed evidence has its own independent retention budget.
	maxAdmissionPayloadBytes = 256 * 1024 * 1024
	maxAdmissionPendingRows  = 10000
)

// WebhookFailureReason is a bounded diagnostic, never raw payload text.
type WebhookFailureReason string

const (
	WebhookFailurePermanent      WebhookFailureReason = "permanent_processing_failure"
	WebhookFailureMissingPayload WebhookFailureReason = "missing_payload"
)

var (
	ErrAdmissionCapacity = errors.New("durable webhook admission capacity reached")
	ErrAdmissionState    = errors.New("inconsistent durable webhook admission state")
)

// AdmitWebhookEvent atomically stores the raw request fingerprint and the
// validated replay payload. A successful commit (WAL NORMAL, process-crash
// durability, not power-loss durability) is the only new-admission proof.
// The single write pool serializes admissions and receipt transitions.
func (db *DBWrapper) AdmitWebhookEvent(ctx context.Context, event *models.OrderedEvent, fingerprint [sha256.Size]byte) (AdmissionOutcome, error) {
	return db.admitWebhookEvent(ctx, event, fingerprint, maxAdmissionPendingRows, maxAdmissionPayloadBytes)
}

func (db *DBWrapper) admitWebhookEvent(ctx context.Context, event *models.OrderedEvent, fingerprint [sha256.Size]byte, maxRows, maxBytes int64) (AdmissionOutcome, error) {
	if event == nil || len(event.RawPayload) == 0 || event.Sequence.DeliveryID == "" {
		return "", ErrAdmissionState
	}
	tx, err := db.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()

	var kind, key, outcome, receivedAt string
	var storedFingerprint []byte
	err = tx.QueryRowContext(ctx, `SELECT event_type, ordering_key, fingerprint, outcome, received_at
		FROM webhook_admission_receipts WHERE delivery_id = ?`, event.Sequence.DeliveryID).
		Scan(&kind, &key, &storedFingerprint, &outcome, &receivedAt)
	if err == nil {
		if kind != event.EventType || key != event.OrderingKey || !bytes.Equal(storedFingerprint, fingerprint[:]) {
			return AdmissionConflict, nil
		}
		switch AdmissionOutcome(outcome) {
		case AdmissionPending:
			// A receipt alone is insufficient evidence of pending replay.
			var storedKind, storedKey, storedStatus, storedReceipt, storedTimestamp string
			var storedPriority int
			var payload sql.NullString
			err = tx.QueryRowContext(ctx, `SELECT event_type, ordering_key, status, raw_payload, received_at, github_timestamp, status_priority
				FROM webhook_events WHERE delivery_id = ?`, event.Sequence.DeliveryID).
				Scan(&storedKind, &storedKey, &storedStatus, &payload, &storedReceipt, &storedTimestamp, &storedPriority)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return "", ErrAdmissionState
				}
				return "", err
			}
			if storedKind != event.EventType || storedKey != event.OrderingKey ||
				storedStatus != "pending" || !payload.Valid || payload.String != string(event.RawPayload) ||
				storedReceipt != receivedAt || storedTimestamp != event.Sequence.Timestamp.UTC().Format(time.RFC3339) ||
				storedPriority != event.StatusPriority {
				return "", ErrAdmissionState
			}
		case AdmissionProcessed, AdmissionFailed:
			// Terminal receipts remain authoritative after payload cleanup.
		default:
			return "", ErrAdmissionState
		}
		// No record changes were needed. A cancelled/failed read transaction
		// must still produce a non-success result rather than a false ACK.
		if err := tx.Commit(); err != nil {
			return "", err
		}
		return AdmissionOutcome(outcome), nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}

	// Older spills did not retain the original request fingerprint. Never
	// silently adopt or overwrite a legacy row on a duplicate delivery.
	var exists int
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM webhook_events WHERE delivery_id = ?)", event.Sequence.DeliveryID).Scan(&exists); err != nil {
		return "", err
	}
	if exists == 1 {
		return AdmissionConflict, nil
	}

	usage, err := readWebhookAdmissionUsage(ctx, tx)
	if err != nil {
		return "", err
	}
	if usage.PendingRows >= maxRows || usage.PendingPayloadBytes > maxBytes-int64(len(event.RawPayload)) {
		return "", ErrAdmissionCapacity
	}

	received := event.Sequence.ReceivedAt.UTC().Format(time.RFC3339Nano)
	if _, err := tx.ExecContext(ctx, `INSERT INTO webhook_events
		(delivery_id,event_type,sequence_id,github_timestamp,received_at,raw_payload,status,ordering_key,status_priority)
		VALUES (?,?,?,?,?,?,'pending',?,?)`,
		event.Sequence.DeliveryID, event.EventType, event.Sequence.SequenceID,
		event.Sequence.Timestamp.UTC().Format(time.RFC3339), received, string(event.RawPayload),
		event.OrderingKey, event.StatusPriority); err != nil {
		return "", fmt.Errorf("persist pending webhook: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO webhook_admission_receipts
		(delivery_id,event_type,ordering_key,fingerprint,received_at)
		VALUES (?,?,?,?,?)`, event.Sequence.DeliveryID, event.EventType, event.OrderingKey, fingerprint[:], received); err != nil {
		return "", fmt.Errorf("persist webhook admission receipt: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return AdmissionNew, nil
}

// finishWebhookEvent updates the pending payload row and, if it exists, the
// admission receipt atomically. Legacy pending rows are still replayable.
func (db *DBWrapper) finishWebhookEvent(ctx context.Context, deliveryID string, outcome AdmissionOutcome, reason WebhookFailureReason) error {
	return db.finishWebhookEventWithFailedBudget(ctx, deliveryID, outcome, reason, maxManagedFailedPayloadBytes)
}

func (db *DBWrapper) finishWebhookEventWithFailedBudget(ctx context.Context, deliveryID string, outcome AdmissionOutcome, reason WebhookFailureReason, failedBudget int64) error {
	tx, err := db.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().UTC().Format(time.RFC3339Nano)
	var r sql.Result
	var failureReason, disposition sql.NullString
	switch outcome {
	case AdmissionProcessed:
		r, err = tx.ExecContext(ctx, `UPDATE webhook_events SET status='processed', processed_at=?, raw_payload=NULL, failure_reason=NULL, failed_payload_disposition=NULL
			WHERE delivery_id=? AND status='pending'`, now, deliveryID)
	case AdmissionFailed:
		if reason != WebhookFailurePermanent && reason != WebhookFailureMissingPayload {
			return ErrAdmissionState
		}
		failureReason = sql.NullString{Valid: true, String: string(reason)}
		disposition, err = chooseFailedPayloadDisposition(ctx, tx, deliveryID, reason, failedBudget)
		if err != nil {
			return err
		}
		r, err = tx.ExecContext(ctx, `UPDATE webhook_events SET status='failed', failure_reason=?, failed_payload_disposition=?,
            raw_payload=CASE WHEN ? IN ('compact_budget','compact_missing') THEN NULL ELSE raw_payload END
            WHERE delivery_id=? AND status='pending'`, failureReason, disposition, disposition, deliveryID)
	default:
		return ErrAdmissionState
	}
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil || n != 1 {
		return ErrAdmissionState
	}
	r, err = tx.ExecContext(ctx, `UPDATE webhook_admission_receipts SET outcome=?, terminal_at=?, failure_reason=?, failed_payload_disposition=?
		WHERE delivery_id=? AND outcome='pending'`, outcome, now, failureReason, disposition, deliveryID)
	if err != nil {
		return err
	}
	n, err = r.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var exists int
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM webhook_admission_receipts WHERE delivery_id = ?)", deliveryID).Scan(&exists); err != nil {
			return err
		}
		if exists != 0 {
			return ErrAdmissionState
		}
	}
	return tx.Commit()
}

// nativeMutationReceipt is evaluated inside the same native domain transaction.
// No receipt means a legacy replay or direct programmatic write; preserve its
// previous semantics without inventing historical evidence.
func nativeMutationReceipt(ctx context.Context, tx *sql.Tx, deliveryID, eventType, orderingKey string) (tracked, committed bool, err error) {
	if deliveryID == "" {
		return false, false, nil
	}
	var kind, key, outcome string
	var effect int
	err = tx.QueryRowContext(ctx, `SELECT event_type, ordering_key, outcome, native_effect_committed
        FROM webhook_admission_receipts WHERE delivery_id=?`, deliveryID).Scan(&kind, &key, &outcome, &effect)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	if kind != eventType || key != orderingKey || outcome != string(AdmissionPending) {
		return false, false, ErrAdmissionState
	}
	return true, effect == 1, nil
}

// commitNativeMutation records the native database effect atomically with
// the actual domain write. On a genuine same-delivery replay, skip a second
// native upsert (including changing reconciliation's local update clock).
// Other deliveries have their own receipts; non-webhook writes keep working.
func commitNativeMutation(ctx context.Context, tx *sql.Tx, deliveryID string, tracked bool) error {
	if tracked {
		result, err := tx.ExecContext(ctx, `UPDATE webhook_admission_receipts SET native_effect_committed=1
            WHERE delivery_id=? AND outcome='pending' AND native_effect_committed=0`, deliveryID)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count != 1 {
			return ErrAdmissionState
		}
	}
	return tx.Commit()
}
