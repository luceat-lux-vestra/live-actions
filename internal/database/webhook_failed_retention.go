package database

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const (
	maxManagedFailedPayloadBytes  = 64 * 1024 * 1024
	managedFailedPayloadRetention = 7 * 24 * time.Hour
	MaxFailedPayloadExpiryBatch   = 500
)

// chooseFailedPayloadDisposition is evaluated inside the terminal failure
// transaction. A receipt proves that this is governed by the new policy;
// legacy events without a receipt keep their raw payload and NULL disposition.
func chooseFailedPayloadDisposition(ctx context.Context, tx *sql.Tx, deliveryID string, reason WebhookFailureReason, budget int64) (sql.NullString, error) {
	var outcome string
	err := tx.QueryRowContext(ctx, "SELECT outcome FROM webhook_admission_receipts WHERE delivery_id=?", deliveryID).Scan(&outcome)
	if errors.Is(err, sql.ErrNoRows) {
		return sql.NullString{}, nil
	}
	if err != nil {
		return sql.NullString{}, err
	}
	if outcome != string(AdmissionPending) {
		return sql.NullString{}, ErrAdmissionState
	}
	var status string
	var payloadBytes sql.NullInt64
	err = tx.QueryRowContext(ctx, "SELECT status,length(CAST(raw_payload AS BLOB)) FROM webhook_events WHERE delivery_id=?", deliveryID).Scan(&status, &payloadBytes)
	if errors.Is(err, sql.ErrNoRows) {
		return sql.NullString{}, ErrAdmissionState
	}
	if err != nil {
		return sql.NullString{}, err
	}
	if status != "pending" {
		return sql.NullString{}, ErrAdmissionState
	}
	if !payloadBytes.Valid || payloadBytes.Int64 == 0 {
		return sql.NullString{String: "compact_missing", Valid: true}, nil
	}
	if reason == WebhookFailureMissingPayload {
		return sql.NullString{}, ErrAdmissionState
	}
	usage, err := readWebhookAdmissionUsage(ctx, tx)
	if err != nil {
		return sql.NullString{}, err
	}
	if budget < 0 || payloadBytes.Int64 < 0 {
		return sql.NullString{}, ErrAdmissionState
	}
	if usage.ManagedFailedPayloadBytes > budget-payloadBytes.Int64 {
		// Do not evict previously retained evidence. This specific failure
		// records that its body could not be retained under the policy.
		return sql.NullString{String: "compact_budget", Valid: true}, nil
	}
	return sql.NullString{String: "retained", Valid: true}, nil
}

// ExpireManagedFailedPayloads clears only explicitly governed retained
// terminal failures after seven days. The immutable receipt, failure reason,
// native marker and event metadata remain; neither pending nor legacy raw is
// removed. Each bounded batch updates payload, disposition and counters in
// one transaction; a failure rolls all changes back.
func (db *DBWrapper) ExpireManagedFailedPayloads(ctx context.Context, now time.Time, limit int) (int, error) {
	if limit < 1 || limit > MaxFailedPayloadExpiryBatch || now.IsZero() {
		return 0, ErrAdmissionState
	}
	tx, err := db.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	cutoff := now.UTC().Add(-managedFailedPayloadRetention)
	rows, err := tx.QueryContext(ctx, `SELECT delivery_id,terminal_at FROM webhook_admission_receipts
        WHERE outcome='failed' AND failed_payload_disposition='retained' AND julianday(terminal_at)<=julianday(?)
        ORDER BY terminal_at,delivery_id LIMIT ?`, cutoff.Format(time.RFC3339Nano), limit)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id, stamp string
		if err := rows.Scan(&id, &stamp); err != nil {
			return 0, err
		}
		terminal, err := time.Parse(time.RFC3339Nano, stamp)
		if err != nil {
			return 0, ErrAdmissionState
		}
		// SQLite julianday has finite precision; do not clear a body even
		// fractionally before the exact retention boundary.
		if !terminal.After(cutoff) {
			ids = append(ids, id)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	for _, id := range ids {
		r, err := tx.ExecContext(ctx, `UPDATE webhook_events SET raw_payload=NULL,failed_payload_disposition='expired'
            WHERE delivery_id=? AND status='failed' AND failed_payload_disposition='retained'`, id)
		if err != nil {
			return 0, err
		}
		n, err := r.RowsAffected()
		if err != nil {
			return 0, err
		}
		if n != 1 {
			return 0, ErrAdmissionState
		}
		r, err = tx.ExecContext(ctx, `UPDATE webhook_admission_receipts SET failed_payload_disposition='expired'
            WHERE delivery_id=? AND outcome='failed' AND failed_payload_disposition='retained'`, id)
		if err != nil {
			return 0, err
		}
		n, err = r.RowsAffected()
		if err != nil {
			return 0, err
		}
		if n != 1 {
			return 0, ErrAdmissionState
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return len(ids), nil
}
