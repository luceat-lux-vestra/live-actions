package database

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func admittedFixture(id, payload string) *models.OrderedEvent {
	stamp := time.Now().UTC().Truncate(time.Millisecond)
	return &models.OrderedEvent{
		Sequence:  models.EventSequence{DeliveryID: id, Timestamp: stamp, ReceivedAt: stamp},
		EventType: "workflow_job", RawPayload: []byte(payload), OrderingKey: "job_fixture", StatusPriority: 1,
	}
}

func TestAdmissionCapacityNeverDiscardsExistingWork(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	// A 4-byte authenticated fixture payload. Byte size, not Unicode length,
	// determines the logical retained-payload limit.
	first := admittedFixture("first", "éé")
	a := sha256.Sum256(first.RawPayload)
	outcome, err := db.admitWebhookEvent(ctx, first, a, 2, 6)
	require.NoError(t, err)
	require.Equal(t, AdmissionNew, outcome)
	second := admittedFixture("second", "abc")
	b := sha256.Sum256(second.RawPayload)
	_, err = db.admitWebhookEvent(ctx, second, b, 2, 6)
	require.ErrorIs(t, err, ErrAdmissionCapacity)
	outcome, err = db.admitWebhookEvent(ctx, first, a, 1, 1) // now beyond either cap
	require.NoError(t, err)
	require.Equal(t, AdmissionPending, outcome)

	require.NoError(t, db.MarkEventProcessed(ctx, "first"))
	outcome, err = db.admitWebhookEvent(ctx, second, b, 1, 6)
	require.NoError(t, err)
	require.Equal(t, AdmissionNew, outcome)
	third := admittedFixture("third", "a")
	_, err = db.admitWebhookEvent(ctx, third, sha256.Sum256(third.RawPayload), 1, 6)
	require.ErrorIs(t, err, ErrAdmissionCapacity)
	events, err := db.GetPendingEventsGrouped(ctx, 20)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, "second", events[0].Sequence.DeliveryID)
}

func TestConcurrentMatchingAdmissionsPreserveFirstReceipt(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	event := admittedFixture("same", "{}")
	fingerprint := sha256.Sum256(event.RawPayload)
	var wg sync.WaitGroup
	results := make(chan AdmissionOutcome, 12)
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			outcome, err := db.AdmitWebhookEvent(ctx, event, fingerprint)
			if err != nil {
				t.Error(err)
				return
			}
			results <- outcome
		}()
	}
	wg.Wait()
	close(results)
	var newCount, pendingCount int
	for outcome := range results {
		switch outcome {
		case AdmissionNew:
			newCount++
		case AdmissionPending:
			pendingCount++
		default:
			t.Errorf("unexpected outcome: %s", outcome)
		}
	}
	require.Equal(t, 1, newCount)
	require.Equal(t, 11, pendingCount)
	events, err := db.GetPendingEventsGrouped(ctx, 20)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.True(t, event.Sequence.ReceivedAt.Equal(events[0].Sequence.ReceivedAt))
}

func TestAdmissionReceiptRetentionAndLegacyGuard(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	event := admittedFixture("receipt", "{}")
	fingerprint := sha256.Sum256(event.RawPayload)
	_, err := db.AdmitWebhookEvent(ctx, event, fingerprint)
	require.NoError(t, err)
	require.ErrorIs(t, db.StoreWebhookEvent(ctx, event), ErrAdmissionState)
	require.ErrorIs(t, db.StoreWebhookEvents(ctx, []*models.OrderedEvent{event}), ErrAdmissionState)
	require.NoError(t, db.MarkEventProcessed(ctx, "receipt"))
	require.ErrorIs(t, db.MarkEventFailed(ctx, "receipt", WebhookFailurePermanent), ErrAdmissionState)
	// Successful payload rows may expire under short ordinary retention.
	// Compact receipts must outlive the provider redelivery window.
	ago := time.Now().UTC().Add(-48 * time.Hour).Format(time.RFC3339Nano)
	_, err = db.writeDB.Exec("UPDATE webhook_events SET processed_at=? WHERE delivery_id='receipt'", ago)
	require.NoError(t, err)
	_, err = db.writeDB.Exec("UPDATE webhook_admission_receipts SET terminal_at=? WHERE delivery_id='receipt'", ago)
	require.NoError(t, err)
	_, _, _, err = db.CleanupOldData(ctx, 24*time.Hour)
	require.NoError(t, err)
	var count int
	require.NoError(t, db.readDB.QueryRow("SELECT COUNT(*) FROM webhook_events WHERE delivery_id='receipt'").Scan(&count))
	require.Zero(t, count)
	outcome, err := db.AdmitWebhookEvent(ctx, event, fingerprint)
	require.NoError(t, err)
	require.Equal(t, AdmissionProcessed, outcome)
	require.ErrorIs(t, db.StoreWebhookEvent(ctx, event), ErrAdmissionState)
	// Even inconsistent old timestamps must never erase unresolved rows.
	for _, status := range []string{"pending", "failed"} {
		_, err = db.writeDB.Exec(`INSERT INTO webhook_events
            (delivery_id,event_type,sequence_id,github_timestamp,received_at,processed_at,raw_payload,status,ordering_key,status_priority)
            VALUES (?,?,0,?,?,?,?,?,?,0)`, "legacy-"+status, "workflow_job", ago, ago, ago, "{}", status, "legacy")
		require.NoError(t, err)
	}
	_, _, _, err = db.CleanupOldData(ctx, 24*time.Hour)
	require.NoError(t, err)
	require.NoError(t, db.readDB.QueryRow("SELECT COUNT(*) FROM webhook_events WHERE delivery_id IN ('legacy-pending','legacy-failed')").Scan(&count))
	require.Equal(t, 2, count)

}

func TestAdmissionMigrationPreservesLegacyPending(t *testing.T) {
	for _, version := range []int{15, 16, 17} {
		t.Run(fmt.Sprintf("v%d-to-v18", version), func(t *testing.T) {
			db := newTestDBAtVersion(t, version)
			ctx := context.Background()
			old := admittedFixture("legacy", "{}")
			_, err := db.writeDB.Exec(`INSERT INTO webhook_events
                (delivery_id,event_type,sequence_id,github_timestamp,received_at,raw_payload,status,ordering_key,status_priority)
                VALUES (?,?,?,?,?,?,'pending',?,?)`, old.Sequence.DeliveryID, old.EventType, 0,
				old.Sequence.Timestamp.Format(time.RFC3339), old.Sequence.ReceivedAt.Format(time.RFC3339Nano),
				string(old.RawPayload), old.OrderingKey, old.StatusPriority)
			require.NoError(t, err)
			require.NoError(t, RunMigrations(db.writeDB))
			require.NoError(t, RunMigrations(db.writeDB))
			var maxVersion, count int
			require.NoError(t, db.readDB.QueryRow("SELECT MAX(version),COUNT(*) FROM schema_migrations").Scan(&maxVersion, &count))
			require.Equal(t, 18, maxVersion)
			require.Equal(t, 18, count)
			require.NoError(t, db.readDB.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_workflow_runs_status'").Scan(&count))
			require.Equal(t, 1, count)
			events, err := db.GetPendingEventsGrouped(ctx, 10)
			require.NoError(t, err)
			require.Len(t, events, 1)
			require.Equal(t, "legacy", events[0].Sequence.DeliveryID)
			require.Equal(t, old.RawPayload, events[0].RawPayload)
			outcome, err := db.AdmitWebhookEvent(ctx, old, sha256.Sum256(old.RawPayload))
			require.NoError(t, err)
			require.Equal(t, AdmissionConflict, outcome)
			require.NoError(t, db.MarkEventProcessed(ctx, "legacy"))
			require.NoError(t, db.readDB.QueryRow("SELECT COUNT(*) FROM webhook_admission_receipts").Scan(&count))
			require.Zero(t, count)
			newEvent := admittedFixture("new", "{}")
			outcome, err = db.AdmitWebhookEvent(ctx, newEvent, sha256.Sum256(newEvent.RawPayload))
			require.NoError(t, err)
			require.Equal(t, AdmissionNew, outcome)
		})
	}
}
