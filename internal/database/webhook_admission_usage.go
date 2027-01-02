package database

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// WebhookAdmissionUsage separates pending intake capacity from managed
// failed raw retention; legacy failed evidence is reported, never purged.
type WebhookAdmissionUsage struct {
	PendingRows, PendingPayloadBytes int64
	FailedRows, FailedPayloadBytes   int64
	ManagedFailedPayloadBytes        int64
	RowLimit, PayloadByteLimit       int64
	ManagedFailedPayloadByteLimit    int64
}

func (u WebhookAdmissionUsage) LegacyFailedPayloadBytes() int64 {
	return u.FailedPayloadBytes - u.ManagedFailedPayloadBytes
}
func (u WebhookAdmissionUsage) AtCapacity() bool {
	return u.PendingRows >= u.RowLimit || u.PendingPayloadBytes >= u.PayloadByteLimit
}

type admissionUsageReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

const webhookAdmissionUsageQuery = `SELECT pending_rows,pending_payload_bytes,failed_rows,failed_payload_bytes,managed_failed_payload_bytes
        FROM webhook_admission_usage WHERE id=1`

func readWebhookAdmissionUsage(ctx context.Context, reader admissionUsageReader) (WebhookAdmissionUsage, error) {
	u := WebhookAdmissionUsage{RowLimit: maxAdmissionPendingRows, PayloadByteLimit: maxAdmissionPayloadBytes, ManagedFailedPayloadByteLimit: maxManagedFailedPayloadBytes}
	err := reader.QueryRowContext(ctx, webhookAdmissionUsageQuery).Scan(&u.PendingRows, &u.PendingPayloadBytes, &u.FailedRows, &u.FailedPayloadBytes, &u.ManagedFailedPayloadBytes)
	if errors.Is(err, sql.ErrNoRows) {
		return WebhookAdmissionUsage{}, ErrAdmissionState
	}
	if err != nil {
		return WebhookAdmissionUsage{}, err
	}
	if u.PendingRows < 0 || u.FailedRows < 0 || u.PendingPayloadBytes < 0 || u.FailedPayloadBytes < 0 ||
		u.ManagedFailedPayloadBytes < 0 || u.ManagedFailedPayloadBytes > u.FailedPayloadBytes || u.PendingRows > math.MaxInt64-u.FailedRows || u.PendingPayloadBytes > math.MaxInt64-u.FailedPayloadBytes {
		return WebhookAdmissionUsage{}, ErrAdmissionState
	}
	return u, nil
}

// WebhookAdmissionUsage uses the read pool to avoid competing with writes.
func (db *DBWrapper) WebhookAdmissionUsage(ctx context.Context) (WebhookAdmissionUsage, error) {
	return readWebhookAdmissionUsage(ctx, db.readDB)
}

// WebhookFailureUsage is bounded aggregate metadata, never payload or hash.
type WebhookFailureUsage struct {
	Reason, Disposition string
	Rows                int64
}
type WebhookAdmissionDiagnostics struct {
	Usage    WebhookAdmissionUsage
	Failures []WebhookFailureUsage
}

// WebhookAdmissionDiagnostics reads both fixed-size projections in one
// read transaction so metrics show a consistent usage/classification sample.
func (db *DBWrapper) WebhookAdmissionDiagnostics(ctx context.Context) (WebhookAdmissionDiagnostics, error) {
	tx, err := db.readDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return WebhookAdmissionDiagnostics{}, err
	}
	defer func() { _ = tx.Rollback() }()
	u, err := readWebhookAdmissionUsage(ctx, tx)
	if err != nil {
		return WebhookAdmissionDiagnostics{}, err
	}
	rows, err := tx.QueryContext(ctx, "SELECT reason, disposition, row_count FROM webhook_failure_usage ORDER BY reason, disposition")
	if err != nil {
		return WebhookAdmissionDiagnostics{}, err
	}
	defer rows.Close()
	out := WebhookAdmissionDiagnostics{Usage: u}
	var total int64
	for rows.Next() {
		var f WebhookFailureUsage
		if err := rows.Scan(&f.Reason, &f.Disposition, &f.Rows); err != nil {
			return WebhookAdmissionDiagnostics{}, err
		}
		if f.Rows < 0 || total > math.MaxInt64-f.Rows {
			return WebhookAdmissionDiagnostics{}, ErrAdmissionState
		}
		total += f.Rows
		out.Failures = append(out.Failures, f)
	}
	if err := rows.Err(); err != nil {
		return WebhookAdmissionDiagnostics{}, err
	}
	if err := rows.Close(); err != nil {
		return WebhookAdmissionDiagnostics{}, err
	}
	if len(out.Failures) != 15 || total != u.FailedRows {
		return WebhookAdmissionDiagnostics{}, ErrAdmissionState
	}
	if err := tx.Commit(); err != nil {
		return WebhookAdmissionDiagnostics{}, err
	}
	return out, nil
}

// AdmissionFailureCategory exposes only a bounded operational classification;
// never log or label with arbitrary driver error strings or request data.
func AdmissionFailureCategory(err error) string {
	switch {
	case errors.Is(err, ErrAdmissionCapacity):
		return "capacity"
	case errors.Is(err, ErrAdmissionState):
		return "inconsistent_state"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	}
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) {
		// SQLite extended codes retain the primary result code in the
		// low byte; distinguish contention and storage/I/O without text.
		switch sqliteErr.Code() & 0xff {
		case sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED:
			return "contention"
		case sqlite3.SQLITE_ERROR, sqlite3.SQLITE_SCHEMA:
			// A missing table/column can be SQLITE_ERROR rather than SQLITE_SCHEMA.
			// Do not claim version drift from the code alone.
			return "schema_or_query_error"
		case sqlite3.SQLITE_FULL, sqlite3.SQLITE_IOERR, sqlite3.SQLITE_READONLY, sqlite3.SQLITE_CANTOPEN, sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB:
			return "storage"
		}
	}
	return "database_error"
}
