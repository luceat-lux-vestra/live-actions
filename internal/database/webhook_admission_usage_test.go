package database

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func checkWebhookUsage(t *testing.T, db *DBWrapper, pending, pendingBytes, failed, failedBytes int64) {
	t.Helper()
	usage, err := db.WebhookAdmissionUsage(context.Background())
	require.NoError(t, err)
	require.Equal(t, pending, usage.PendingRows)
	require.Equal(t, pendingBytes, usage.PendingPayloadBytes)
	require.Equal(t, failed, usage.FailedRows)
	require.Equal(t, failedBytes, usage.FailedPayloadBytes)
	// Independent scratch aggregate validates the transactional projection.
	var a, b, c, d int64
	require.NoError(t, db.readDB.QueryRow(`SELECT
        COALESCE(SUM(status='pending'),0),
        COALESCE(SUM(CASE WHEN status='pending' THEN length(CAST(raw_payload AS BLOB)) ELSE 0 END),0),
        COALESCE(SUM(status='failed'),0),
        COALESCE(SUM(CASE WHEN status='failed' THEN length(CAST(raw_payload AS BLOB)) ELSE 0 END),0)
        FROM webhook_events`).Scan(&a, &b, &c, &d))
	require.Equal(t, []int64{pending, pendingBytes, failed, failedBytes}, []int64{a, b, c, d})
}

func TestWebhookAdmissionUsageTracksTransactionalQueueWrites(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	checkWebhookUsage(t, db, 0, 0, 0, 0)
	first := admittedFixture("first", "éé") // UTF-8 byte length is four.
	hash := sha256.Sum256(first.RawPayload)
	outcome, err := db.AdmitWebhookEvent(ctx, first, hash)
	require.NoError(t, err)
	require.Equal(t, AdmissionNew, outcome)
	checkWebhookUsage(t, db, 1, 4, 0, 0)
	outcome, err = db.AdmitWebhookEvent(ctx, first, hash)
	require.NoError(t, err)
	require.Equal(t, AdmissionPending, outcome)
	checkWebhookUsage(t, db, 1, 4, 0, 0)
	legacy := admittedFixture("legacy", "{}")
	require.NoError(t, db.StoreWebhookEvent(ctx, legacy))
	checkWebhookUsage(t, db, 2, 6, 0, 0)
	legacy.RawPayload = []byte("abcdef")
	require.NoError(t, db.StoreWebhookEvents(ctx, []*models.OrderedEvent{legacy}))
	checkWebhookUsage(t, db, 2, 10, 0, 0)
	require.NoError(t, db.DeferEventRetry(ctx, "legacy", time.Now().Add(time.Minute)))
	checkWebhookUsage(t, db, 2, 10, 0, 0)
	require.NoError(t, db.MarkEventProcessed(ctx, "first"))
	checkWebhookUsage(t, db, 1, 6, 0, 0)
	require.NoError(t, db.MarkEventFailed(ctx, "legacy", WebhookFailurePermanent))
	checkWebhookUsage(t, db, 0, 0, 1, 6)

	// Failed evidence remains intact under the current retention policy.
	var payload string
	require.NoError(t, db.readDB.QueryRow("SELECT raw_payload FROM webhook_events WHERE delivery_id='legacy'").Scan(&payload))
	require.Equal(t, "abcdef", payload)
	// Legacy failed evidence retains bytes but no longer starves pending intake.
	outcome, err = db.admitWebhookEvent(ctx, admittedFixture("cap", "x"), sha256.Sum256([]byte("x")), 1, 100)
	require.NoError(t, err)
	require.Equal(t, AdmissionNew, outcome)
	checkWebhookUsage(t, db, 1, 1, 1, 6)
	_, err = db.admitWebhookEvent(ctx, admittedFixture("cap2", "x"), sha256.Sum256([]byte("x")), 1, 100)
	require.ErrorIs(t, err, ErrAdmissionCapacity)
	require.NoError(t, db.MarkEventProcessed(ctx, "cap"))
	checkWebhookUsage(t, db, 0, 0, 1, 6)

	// A failed receipt INSERT must roll back both pending and counter writes.
	_, err = db.writeDB.Exec(`CREATE TRIGGER fixture_abort_receipt BEFORE INSERT ON webhook_admission_receipts BEGIN SELECT RAISE(ABORT,'fixture abort'); END`)
	require.NoError(t, err)
	failedAdmission := admittedFixture("fixture-abort", "abc")
	_, err = db.AdmitWebhookEvent(ctx, failedAdmission, sha256.Sum256(failedAdmission.RawPayload))
	require.Error(t, err)
	checkWebhookUsage(t, db, 0, 0, 1, 6)
	_, err = db.writeDB.Exec("DROP TRIGGER fixture_abort_receipt")
	require.NoError(t, err)

	// A scratch administrative repair and delete, exercised only to prove
	// accounting consistency; production code does not purge failed evidence.
	_, err = db.writeDB.Exec("UPDATE webhook_events SET raw_payload=NULL WHERE delivery_id='legacy'")
	require.NoError(t, err)
	checkWebhookUsage(t, db, 0, 0, 1, 0)
	_, err = db.writeDB.Exec("DELETE FROM webhook_events WHERE delivery_id='legacy'")
	require.NoError(t, err)
	checkWebhookUsage(t, db, 0, 0, 0, 0)
}

func TestWebhookAdmissionUsageBackfillsPreservedLegacyRows(t *testing.T) {
	for _, version := range []int{15, 16, 17} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			db := newTestDBAtVersion(t, version)
			for _, item := range []struct {
				id, status string
				payload    any
			}{
				{"old-pending", "pending", "éé"},
				{"old-failed", "failed", "abcdef"},
				{"old-missing", "failed", nil},
			} {
				_, err := db.writeDB.Exec(`INSERT INTO webhook_events
                    (delivery_id,event_type,sequence_id,github_timestamp,received_at,raw_payload,status,ordering_key,status_priority)
                    VALUES (?,'workflow_job',0,'2000-01-01T00:00:00Z','2000-01-01T00:00:00Z',?,?,'fixture',0)`, item.id, item.payload, item.status)
				require.NoError(t, err)
			}
			require.NoError(t, RunMigrations(db.writeDB))
			require.NoError(t, RunMigrations(db.writeDB))
			checkWebhookUsage(t, db, 1, 4, 2, 6)
			var payload string
			require.NoError(t, db.readDB.QueryRow("SELECT raw_payload FROM webhook_events WHERE delivery_id='old-failed'").Scan(&payload))
			require.Equal(t, "abcdef", payload)
			var n int
			require.NoError(t, db.readDB.QueryRow("SELECT COUNT(*) FROM webhook_admission_receipts").Scan(&n))
			require.Zero(t, n)
			diag, err := db.WebhookAdmissionDiagnostics(context.Background())
			require.NoError(t, err)
			require.Zero(t, diag.Usage.ManagedFailedPayloadBytes)
			require.EqualValues(t, 6, diag.Usage.LegacyFailedPayloadBytes())
			for _, f := range diag.Failures {
				if f.Reason == "legacy_unknown" && f.Disposition == "legacy_untouched" {
					require.EqualValues(t, 2, f.Rows)
				} else {
					require.Zero(t, f.Rows)
				}
			}
		})
	}
}

func TestWebhookAdmissionUsageUsesSingleRowProjection(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	var id, parent, unused int
	var detail string
	require.NoError(t, db.readDB.QueryRow("EXPLAIN QUERY PLAN "+webhookAdmissionUsageQuery).Scan(&id, &parent, &unused, &detail))
	require.Contains(t, detail, "INTEGER PRIMARY KEY")
	require.NotContains(t, detail, "webhook_events")
	_, err := db.writeDB.Exec("DELETE FROM webhook_admission_usage WHERE id=1")
	require.NoError(t, err)
	_, err = db.WebhookAdmissionUsage(context.Background())
	require.ErrorIs(t, err, ErrAdmissionState)
	event := admittedFixture("missing-counter", "{}")
	_, err = db.AdmitWebhookEvent(context.Background(), event, sha256.Sum256(event.RawPayload))
	require.ErrorIs(t, err, ErrAdmissionState)
	// Legacy helpers are guarded too: accounting's singleton is required.
	require.Error(t, db.StoreWebhookEvent(context.Background(), event))
	var n int
	require.NoError(t, db.readDB.QueryRow("SELECT COUNT(*) FROM webhook_events").Scan(&n))
	require.Zero(t, n)
}

func TestAdmissionFailureCategoryIsBounded(t *testing.T) {
	for _, test := range []struct {
		err    error
		reason string
	}{
		{ErrAdmissionCapacity, "capacity"},
		{fmt.Errorf("wrap: %w", ErrAdmissionState), "inconsistent_state"},
		{context.Canceled, "canceled"},
		{fmt.Errorf("wait: %w", context.DeadlineExceeded), "deadline"},
		{errors.New("fixture sensitive text"), "database_error"},
	} {
		require.Equal(t, test.reason, AdmissionFailureCategory(test.err))
	}
}
