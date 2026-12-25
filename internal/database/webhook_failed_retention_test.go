package database

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func admitRetentionFixture(t *testing.T, db *DBWrapper, id, payload string) {
	t.Helper()
	ev := admittedFixture(id, payload)
	outcome, err := db.AdmitWebhookEvent(context.Background(), ev, sha256.Sum256(ev.RawPayload))
	require.NoError(t, err)
	require.Equal(t, AdmissionNew, outcome)
}
func requireFailureDisposition(t *testing.T, db *DBWrapper, id, expected string, wantedPayload *string) {
	t.Helper()
	var eventDisposition, receiptDisposition, receiptOutcome, reason string
	var raw sql.NullString
	require.NoError(t, db.readDB.QueryRow("SELECT failed_payload_disposition,raw_payload FROM webhook_events WHERE delivery_id=? AND status='failed'", id).Scan(&eventDisposition, &raw))
	require.NoError(t, db.readDB.QueryRow("SELECT failed_payload_disposition,outcome,failure_reason FROM webhook_admission_receipts WHERE delivery_id=?", id).Scan(&receiptDisposition, &receiptOutcome, &reason))
	require.Equal(t, expected, eventDisposition)
	require.Equal(t, expected, receiptDisposition)
	require.Equal(t, "failed", receiptOutcome)
	require.NotEmpty(t, reason)
	if wantedPayload == nil {
		require.False(t, raw.Valid)
	} else {
		require.True(t, raw.Valid)
		require.Equal(t, *wantedPayload, raw.String)
	}
}

func TestManagedFailedPayloadBudgetDoesNotStarvePendingOrEvictEvidence(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	retained := "éé" // four UTF-8 bytes
	admitRetentionFixture(t, db, "retained", retained)
	require.NoError(t, db.finishWebhookEventWithFailedBudget(ctx, "retained", AdmissionFailed, WebhookFailurePermanent, 4))
	requireFailureDisposition(t, db, "retained", "retained", &retained)
	admitRetentionFixture(t, db, "budget", "abc")
	require.NoError(t, db.finishWebhookEventWithFailedBudget(ctx, "budget", AdmissionFailed, WebhookFailurePermanent, 4))
	requireFailureDisposition(t, db, "budget", "compact_budget", nil)
	requireFailureDisposition(t, db, "retained", "retained", &retained)
	// Failed managed evidence at its byte cap does not fill the separate
	// pending cap. Matching compact terminal retry remains failed.
	ev := admittedFixture("pending", "{}")
	outcome, err := db.admitWebhookEvent(ctx, ev, sha256.Sum256(ev.RawPayload), 1, 2)
	require.NoError(t, err)
	require.Equal(t, AdmissionNew, outcome)
	_, err = db.admitWebhookEvent(ctx, admittedFixture("overflow", "x"), sha256.Sum256([]byte("x")), 1, 2)
	require.ErrorIs(t, err, ErrAdmissionCapacity)
	retry := admittedFixture("budget", "abc")
	outcome, err = db.AdmitWebhookEvent(ctx, retry, sha256.Sum256(retry.RawPayload))
	require.NoError(t, err)
	require.Equal(t, AdmissionFailed, outcome)
	u, err := db.WebhookAdmissionUsage(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, u.PendingRows)
	require.EqualValues(t, 2, u.PendingPayloadBytes)
	require.EqualValues(t, 2, u.FailedRows)
	require.EqualValues(t, 4, u.FailedPayloadBytes)
	require.EqualValues(t, 4, u.ManagedFailedPayloadBytes)
	require.Zero(t, u.LegacyFailedPayloadBytes())

	// Legacy failures retain their original body, are reported separately,
	// and never consume the managed failed or pending logical budget.
	legacy := admittedFixture("legacy", "legacy-body")
	require.NoError(t, db.StoreWebhookEvent(ctx, legacy))
	require.NoError(t, db.MarkEventFailed(ctx, "legacy", WebhookFailurePermanent))
	var oldRaw string
	var oldDisposition sql.NullString
	require.NoError(t, db.readDB.QueryRow("SELECT raw_payload,failed_payload_disposition FROM webhook_events WHERE delivery_id='legacy'").Scan(&oldRaw, &oldDisposition))
	require.Equal(t, "legacy-body", oldRaw)
	require.False(t, oldDisposition.Valid)
	diag, err := db.WebhookAdmissionDiagnostics(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 4, diag.Usage.ManagedFailedPayloadBytes)
	require.EqualValues(t, len(oldRaw), diag.Usage.LegacyFailedPayloadBytes())
	counts := map[string]int64{}
	for _, f := range diag.Failures {
		counts[f.Reason+":"+f.Disposition] = f.Rows
	}
	require.EqualValues(t, 1, counts["permanent_processing_failure:retained"])
	require.EqualValues(t, 1, counts["permanent_processing_failure:compact_budget"])
	require.EqualValues(t, 1, counts["permanent_processing_failure:legacy_untouched"])
}

func TestManagedFailedPayloadExpiryBoundaryAndRollback(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 4, 0, 0, 0, time.UTC)
	cutoff := now.Add(-managedFailedPayloadRetention)
	raw := "{}"
	for _, fixture := range []struct {
		id       string
		terminal time.Time
	}{
		{"old", cutoff.Add(-time.Second)},
		{"exact", cutoff},
		{"just-before-expiry", cutoff.Add(time.Nanosecond)},
		{"recent", cutoff.Add(time.Hour)},
	} {
		admitRetentionFixture(t, db, fixture.id, raw)
		require.NoError(t, db.MarkEventFailed(ctx, fixture.id, WebhookFailurePermanent))
		_, err := db.writeDB.Exec("UPDATE webhook_admission_receipts SET terminal_at=? WHERE delivery_id=?", fixture.terminal.Format(time.RFC3339Nano), fixture.id)
		require.NoError(t, err)
	}
	admitRetentionFixture(t, db, "pending", raw)
	legacy := admittedFixture("legacy", "legacy")
	require.NoError(t, db.StoreWebhookEvent(ctx, legacy))
	require.NoError(t, db.MarkEventFailed(ctx, "legacy", WebhookFailurePermanent))
	_, err := db.writeDB.Exec("UPDATE webhook_events SET processed_at='2000-01-01T00:00:00Z' WHERE delivery_id='legacy'")
	require.NoError(t, err)

	// A failure between payload update and receipt disposition rolls back
	// payload and all accounting changes, not just the receipt.
	_, err = db.writeDB.Exec(`CREATE TRIGGER failed_expiry_fixture BEFORE UPDATE OF failed_payload_disposition ON webhook_admission_receipts
        WHEN NEW.failed_payload_disposition='expired' BEGIN SELECT RAISE(ABORT,'fixture expiry rollback'); END`)
	require.NoError(t, err)
	n, err := db.ExpireManagedFailedPayloads(ctx, now, MaxFailedPayloadExpiryBatch)
	require.Error(t, err)
	require.Zero(t, n)
	requireFailureDisposition(t, db, "old", "retained", &raw)
	requireFailureDisposition(t, db, "exact", "retained", &raw)
	u, err := db.WebhookAdmissionUsage(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 8, u.ManagedFailedPayloadBytes)
	_, err = db.writeDB.Exec("DROP TRIGGER failed_expiry_fixture")
	require.NoError(t, err)
	n, err = db.ExpireManagedFailedPayloads(ctx, now, 1)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	requireFailureDisposition(t, db, "old", "expired", nil)
	requireFailureDisposition(t, db, "exact", "retained", &raw)
	n, err = db.ExpireManagedFailedPayloads(ctx, now, MaxFailedPayloadExpiryBatch)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	requireFailureDisposition(t, db, "exact", "expired", nil)
	requireFailureDisposition(t, db, "just-before-expiry", "retained", &raw)
	requireFailureDisposition(t, db, "recent", "retained", &raw)
	var body string
	require.NoError(t, db.readDB.QueryRow("SELECT raw_payload FROM webhook_events WHERE delivery_id='legacy'").Scan(&body))
	require.Equal(t, "legacy", body)
	require.NoError(t, db.readDB.QueryRow("SELECT raw_payload FROM webhook_events WHERE delivery_id='pending' AND status='pending'").Scan(&body))
	require.Equal(t, raw, body)
	old := admittedFixture("old", raw)
	out, err := db.AdmitWebhookEvent(ctx, old, sha256.Sum256(old.RawPayload))
	require.NoError(t, err)
	require.Equal(t, AdmissionFailed, out)
	diag, err := db.WebhookAdmissionDiagnostics(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 4, diag.Usage.ManagedFailedPayloadBytes)
	counts := map[string]int64{}
	for _, f := range diag.Failures {
		counts[f.Reason+":"+f.Disposition] = f.Rows
	}
	require.EqualValues(t, 2, counts["permanent_processing_failure:expired"])
	require.EqualValues(t, 2, counts["permanent_processing_failure:retained"])
}

func TestManagedFailedDispositionAndCountersRollbackTogether(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	admitRetentionFixture(t, db, "failure", "{}")
	_, err := db.writeDB.Exec(`CREATE TRIGGER failure_receipt_fixture BEFORE UPDATE OF outcome ON webhook_admission_receipts
        WHEN NEW.outcome='failed' BEGIN SELECT RAISE(ABORT,'fixture terminal rollback'); END`)
	require.NoError(t, err)
	err = db.finishWebhookEventWithFailedBudget(ctx, "failure", AdmissionFailed, WebhookFailurePermanent, 0)
	require.Error(t, err)
	var status, raw string
	require.NoError(t, db.readDB.QueryRow("SELECT status,raw_payload FROM webhook_events WHERE delivery_id='failure'").Scan(&status, &raw))
	require.Equal(t, "pending", status)
	require.Equal(t, "{}", raw)
	diag, err := db.WebhookAdmissionDiagnostics(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, diag.Usage.PendingRows)
	require.Zero(t, diag.Usage.FailedRows)
	_, err = db.writeDB.Exec("DROP TRIGGER failure_receipt_fixture")
	require.NoError(t, err)
	require.NoError(t, db.finishWebhookEventWithFailedBudget(ctx, "failure", AdmissionFailed, WebhookFailurePermanent, 0))
	requireFailureDisposition(t, db, "failure", "compact_budget", nil)
}
