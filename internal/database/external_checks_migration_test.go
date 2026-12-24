package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
)

func TestExternalChecksUpgradeExistingDatabase(t *testing.T) {
	logger.InitLogger("error")
	filename := filepath.Join(t.TempDir(), "upgrade.db")
	legacy, err := sql.Open("sqlite", filename)
	require.NoError(t, err)
	t.Cleanup(func() { _ = legacy.Close() })

	_, err = legacy.Exec(`CREATE TABLE schema_migrations (
		version INTEGER PRIMARY KEY,
		applied_at TEXT NOT NULL DEFAULT (datetime('now'))
	)`)
	require.NoError(t, err)
	for i, path := range []string{
		"migrations/000001_create_initial_schema.up.sql",
		"migrations/000002_add_missing_indexes.up.sql",
	} {
		data, err := migrationsFS.ReadFile(path)
		require.NoError(t, err)
		_, err = legacy.Exec(string(data))
		require.NoError(t, err)
		_, err = legacy.Exec("INSERT INTO schema_migrations (version) VALUES (?)", i+1)
		require.NoError(t, err)
	}
	now := time.Now().UTC()
	_, err = legacy.Exec(`INSERT INTO workflow_runs (id, name, status, repository, created_at)
		VALUES (1, 'existing run', 'in_progress', 'owner/repo', ?)`, now.Format(time.RFC3339))
	require.NoError(t, err)
	_, err = legacy.Exec(`INSERT INTO workflow_jobs (id, name, run_id, status, created_at)
		VALUES (2, 'existing job', 1, 'in_progress', ?)`, now.Format(time.RFC3339))
	require.NoError(t, err)
	require.NoError(t, legacy.Close())

	w, r, err := InitDB(filename)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
	require.NoError(t, RunMigrations(w))

	var versions int
	require.NoError(t, r.QueryRow("SELECT COUNT(*) FROM schema_migrations").Scan(&versions))
	require.Equal(t, 17, versions)
	for _, name := range []string{"idx_webhook_events_status_received_jd", "idx_webhook_events_status_retry_after", "idx_webhook_events_pending_key_retry", "idx_workflow_runs_status"} {
		var count int
		require.NoError(t, r.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?", name).Scan(&count))
		require.Equal(t, 1, count)
	}
	var legacyAttempt int64
	require.NoError(t, r.QueryRow("SELECT run_attempt FROM workflow_runs WHERE id = 1").Scan(&legacyAttempt))
	require.Zero(t, legacyAttempt)
	require.NoError(t, r.QueryRow("SELECT run_attempt FROM workflow_jobs WHERE id = 2").Scan(&legacyAttempt))
	require.Zero(t, legacyAttempt)
	db := NewDBWrapper(w, r)
	ctx := context.Background()
	running, queued, err := db.GetCurrentJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, running)
	require.Zero(t, queued)

	check := checkObservationEvent(12, 41, "created", "queued")
	inserted, err := db.StoreCheckRunObservation(ctx, check, "check", now)
	require.NoError(t, err)
	require.True(t, inserted)
	status := models.CommitStatusEvent{
		ID: 41, Repository: check.Repository, SHA: check.CheckRun.HeadSHA,
		Context: "ci/custom", State: "pending", CreatedAt: now,
	}
	inserted, err = db.StoreCommitStatusObservation(ctx, status, "status", now)
	require.NoError(t, err)
	require.True(t, inserted)
	checks, err := db.ListCheckRunStates(ctx, models.CheckRunFilter{Limit: 10})
	require.NoError(t, err)
	require.Len(t, checks, 1)
	statuses, err := db.ListCommitStatusStates(ctx, models.CommitStatusFilter{Limit: 10})
	require.NoError(t, err)
	require.Len(t, statuses, 1)

	_, _, _, err = db.CleanupOldData(ctx, 24*time.Hour)
	require.NoError(t, err)
	running, queued, err = db.GetCurrentJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, running)
	require.Zero(t, queued)
}

func TestSharedReviewCommandMigration(t *testing.T) {
	logger.InitLogger("error")
	w, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "review-upgrade.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	schema, err := migrationsFS.ReadFile("migrations/000005_review_activity.up.sql")
	require.NoError(t, err)
	_, err = w.Exec(string(schema))
	require.NoError(t, err)
	for _, row := range []struct {
		id                   int
		provider, kind, mode string
	}{
		{1, "PR-Agent", "requested", "incremental"},
		{2, "PR-Agent", "requested", "unspecified"},
		{3, "PR-Agent", "review_published", "incremental"},
		{4, "CodeRabbit", "requested", "full"},
	} {
		_, err := w.Exec(`INSERT INTO review_activity
			(id, repository_id, repository_name, pr_number, provider, actor, kind, mode,
			 event_type, source_id, occurred_at_ms, received_at_ms, delivery_id)
			VALUES (?, 1, 'owner/repo', 2, ?, 'actor', ?, ?, 'issue_comment', ?, 10, 20, ?)`,
			row.id, row.provider, row.kind, row.mode, row.id, row.id)
		require.NoError(t, err)
	}
	migration, err := migrationsFS.ReadFile("migrations/000011_shared_review_commands.up.sql")
	require.NoError(t, err)
	_, err = w.Exec(string(migration))
	require.NoError(t, err)
	for i, want := range []string{"Unclassified", "Unclassified", "PR-Agent", "CodeRabbit"} {
		var provider string
		var sourceID, occurred, received int
		require.NoError(t, w.QueryRow("SELECT provider, source_id, occurred_at_ms, received_at_ms FROM review_activity WHERE id = ?", i+1).Scan(&provider, &sourceID, &occurred, &received))
		require.Equal(t, want, provider)
		require.Equal(t, i+1, sourceID)
		require.Equal(t, 10, occurred)
		require.Equal(t, 20, received)
	}
}

func TestSharedReviewCommandsRepairAfterBinaryRollback(t *testing.T) {
	logger.InitLogger("error")
	filename := filepath.Join(t.TempDir(), "rollback-review.db")
	w, r, err := InitDB(filename)
	require.NoError(t, err)
	for _, row := range []struct {
		id, source int
		provider   string
	}{
		{1, 1, "PR-Agent"},
		{2, 1, "Unclassified"},
		{3, 2, "Unclassified"},
		{4, 2, "PR-Agent"},
		{5, 3, "PR-Agent"},
	} {
		_, err := w.Exec(`INSERT INTO review_activity
			(id, repository_id, repository_name, pr_number, provider, actor, kind, mode,
			 event_type, source_id, occurred_at_ms, received_at_ms, delivery_id)
			VALUES (?, 1, 'owner/repo', 2, ?, 'actor', 'requested', 'incremental', 'issue_comment', ?, 10, ?, ?)`,
			row.id, row.provider, row.source, row.id+20, row.id)
		require.NoError(t, err)
	}
	require.NoError(t, r.Close())
	require.NoError(t, w.Close())
	w, r, err = InitDB(filename)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
	db := NewDBWrapper(w, r)
	rows, err := db.ListReviewActivity(context.Background(), 0, 10)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	for i, id := range []int64{5, 3, 1} {
		require.Equal(t, id, rows[i].ID)
		require.Equal(t, "Unclassified", rows[i].Provider)
		require.Equal(t, id+20, rows[i].ReceivedAt.UnixMilli())
	}
	require.NoError(t, repairSharedReviewCommands(w))
	rowsAgain, err := db.ListReviewActivity(context.Background(), 0, 10)
	require.NoError(t, err)
	require.Equal(t, rows, rowsAgain)
}

func TestCustomReviewLabelsSurviveRestartAndLegacyRepair(t *testing.T) {
	logger.InitLogger("error")
	filename := filepath.Join(t.TempDir(), "classified-review.db")
	w, r, err := InitDB(filename)
	require.NoError(t, err)
	now := time.Now().UTC().Truncate(time.Millisecond)
	db := NewDBWrapper(w, r)
	a := models.ReviewActivity{
		Repository: models.CheckRepository{ID: 1, FullName: "owner/repo"},
		PR:         2, Provider: "PR-Agent", Actor: "owner", Kind: "requested",
		Mode: "incremental", EventType: "issue_comment", SourceID: 3,
		OccurredAt: now, ReceivedAt: now,
	}
	added, err := db.StoreReviewActivity(context.Background(), a, "custom")
	require.NoError(t, err)
	require.True(t, added)
	// Simulate an older writer that omits the new provenance column.
	_, err = w.Exec(`INSERT INTO review_activity
		(repository_id, repository_name, pr_number, provider, actor, kind, mode,
		 event_type, source_id, occurred_at_ms, received_at_ms, delivery_id)
		VALUES (1, 'owner/repo', 2, 'PR-Agent', 'owner', 'requested', 'incremental',
		 'issue_comment', 4, ?, ?, 'legacy')`, now.UnixMilli(), now.UnixMilli())
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.NoError(t, w.Close())
	w, r, err = InitDB(filename)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
	rows, err := NewDBWrapper(w, r).ListReviewActivity(context.Background(), 0, 10)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, "Unclassified", rows[0].Provider)
	require.Equal(t, "PR-Agent", rows[1].Provider)
	require.EqualValues(t, 3, rows[1].SourceID)
}

func TestSubmittedReviewIdentityMigrationPreservesEarliest(t *testing.T) {
	logger.InitLogger("error")
	w, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "review-identity.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	schema, err := migrationsFS.ReadFile("migrations/000005_review_activity.up.sql")
	require.NoError(t, err)
	_, err = w.Exec(string(schema))
	require.NoError(t, err)
	for i, provider := range []string{"Original alias", "Later alias"} {
		_, err = w.Exec(`INSERT INTO review_activity
			(repository_id, repository_name, pr_number, provider, actor, kind, mode,
			 event_type, source_id, occurred_at_ms, received_at_ms, delivery_id)
			VALUES (1, 'owner/repo', 2, ?, 'bot[bot]', 'review_published', '',
			 'pull_request_review', 3, 10, ?, ?)`, provider, i+20, i+1)
		require.NoError(t, err)
	}
	migration, err := migrationsFS.ReadFile("migrations/000012_review_evidence_identity.up.sql")
	require.NoError(t, err)
	_, err = w.Exec(string(migration))
	require.NoError(t, err)
	var count, received int
	var provider string
	require.NoError(t, w.QueryRow("SELECT COUNT(*), provider, received_at_ms FROM review_activity").Scan(&count, &provider, &received))
	require.Equal(t, 1, count)
	require.Equal(t, "Original alias", provider)
	require.Equal(t, 20, received)
}

func TestLegacyOrderingKeyMigrationPreservesSnapshotsAndOrder(t *testing.T) {
	logger.InitLogger("error")
	filename := filepath.Join(t.TempDir(), "legacy-ordering.db")
	legacy, err := sql.Open("sqlite", filename)
	require.NoError(t, err)
	t.Cleanup(func() { _ = legacy.Close() })

	// Build a real pre-migration database, rather than deleting a version
	// marker from an already upgraded schema. Later migrations can leave
	// MAX(version) above the removed marker and skip the correction.
	_, err = legacy.Exec(`CREATE TABLE schema_migrations (
		version INTEGER PRIMARY KEY,
		applied_at TEXT NOT NULL DEFAULT (datetime('now'))
	)`)
	require.NoError(t, err)
	entries, err := migrationsFS.ReadDir("migrations")
	require.NoError(t, err)
	targetVersion := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".up.sql") {
			continue
		}
		var version int
		_, err := fmt.Sscanf(entry.Name(), "%06d_", &version)
		require.NoError(t, err)
		if strings.HasSuffix(entry.Name(), "_legacy_ordering_keys.up.sql") {
			targetVersion = version
			break
		}
		data, err := migrationsFS.ReadFile("migrations/" + entry.Name())
		require.NoError(t, err)
		_, err = legacy.Exec(string(data))
		require.NoError(t, err)
		_, err = legacy.Exec("INSERT INTO schema_migrations (version) VALUES (?)", version)
		require.NoError(t, err)
	}
	require.Positive(t, targetVersion, "legacy ordering migration must exist")
	var currentVersion int
	require.NoError(t, legacy.QueryRow("SELECT COALESCE(MAX(version), 0) FROM schema_migrations").Scan(&currentVersion))
	require.Less(t, currentVersion, targetVersion)

	ctx := context.Background()
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	earlier, err := time.Parse(time.RFC3339Nano, "9999-12-31T23:30:00Z")
	require.NoError(t, err)
	later, err := time.Parse(time.RFC3339Nano, "9999-12-31T23:00:00.123456789-01:00")
	require.NoError(t, err)
	require.True(t, later.After(earlier))
	require.Equal(t, 10000, later.UTC().Year())

	for n, stamp := range []time.Time{now, earlier, later} {
		check := checkObservationEvent(12, 41, "completed", "completed")
		check.CheckRun.CompletedAt = &stamp
		check.CheckRun.Conclusion = "success"
		if n == 2 {
			check.CheckRun.Conclusion = "failure"
		}
		snapshot, err := json.Marshal(check)
		require.NoError(t, err)
		_, err = legacy.Exec(`INSERT INTO check_run_observations
			(repository_id, check_run_id, delivery_id, received_at_ms, snapshot, event_time)
			VALUES (12, 41, ?, ?, ?, ?)`, n, now.UnixMilli(), string(snapshot), stamp.UTC().Format(nativeTimeLayout))
		require.NoError(t, err)
		status := models.CommitStatusEvent{
			ID: int64(n + 1), Repository: check.Repository, SHA: check.CheckRun.HeadSHA,
			Context: "ci/legacy", State: check.CheckRun.Conclusion, CreatedAt: stamp,
		}
		statusSnapshot, err := json.Marshal(status)
		require.NoError(t, err)
		_, err = legacy.Exec(`INSERT INTO commit_status_observations
			(repository_id, status_id, commit_sha, context_key, delivery_id, created_at, received_at_ms, snapshot)
			VALUES (12, ?, ?, 'ci/legacy', ?, ?, ?, ?)`, status.ID, status.SHA, n, stamp.UTC().Format(nativeTimeLayout), now.UnixMilli(), string(statusSnapshot))
		require.NoError(t, err)
	}
	var checkSnapshot, statusSnapshot string
	require.NoError(t, legacy.QueryRow("SELECT snapshot FROM check_run_observations WHERE delivery_id = '2'").Scan(&checkSnapshot))
	require.NoError(t, legacy.QueryRow("SELECT snapshot FROM commit_status_observations WHERE status_id = 3").Scan(&statusSnapshot))
	require.NoError(t, legacy.Close())
	w, r, err := InitDB(filename)
	require.NoError(t, err)
	db := NewDBWrapper(w, r).(*DBWrapper)
	t.Cleanup(func() {
		db.StopExternalQueries()
		_ = r.Close()
		_ = w.Close()
	})
	// InitDB uses the real runner to upgrade from the historical schema.
	// A subsequent run must not apply the ordering correction again.
	require.NoError(t, RunMigrations(w))
	var applied int
	require.NoError(t, r.QueryRow("SELECT COUNT(*) FROM schema_migrations WHERE version = ?", targetVersion).Scan(&applied))
	require.Equal(t, 1, applied)
	var key, snapshot string
	require.NoError(t, db.readDB.QueryRow("SELECT event_time, snapshot FROM check_run_observations WHERE delivery_id = '2'").Scan(&key, &snapshot))
	require.Equal(t, "~"+later.UTC().Format(nativeTimeLayout), key)
	require.Equal(t, checkSnapshot, snapshot)
	require.NoError(t, db.readDB.QueryRow("SELECT created_at, snapshot FROM commit_status_observations WHERE status_id = 3").Scan(&key, &snapshot))
	require.Equal(t, "~"+later.UTC().Format(nativeTimeLayout), key)
	require.Equal(t, statusSnapshot, snapshot)

	chosen, err := db.GetCheckRunState(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, "failure", chosen.Observation.Event.CheckRun.Conclusion)
	require.False(t, chosen.OrderingUncertain)
	list, err := db.ListCheckRunStates(ctx, models.CheckRunFilter{Limit: 10})
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, chosen, list[0])
	history, err := db.GetExternalCheckHistory(ctx, 12, 0, false, now.Add(-time.Hour), now.Add(time.Hour), time.Hour)
	require.NoError(t, err)
	require.Zero(t, history.Completed)
	statuses, err := db.ListCommitStatusStates(ctx, models.CommitStatusFilter{Limit: 10})
	require.NoError(t, err)
	require.Len(t, statuses, 1)
	require.EqualValues(t, 3, statuses[0].Event.ID)
	summary, err := db.SummarizeCommitStatuses(ctx, 12, "", now)
	require.NoError(t, err)
	require.EqualValues(t, 1, summary.Failure)
}
