package database

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
)

// Build the exact prior schema instead of removing only its version marker
// from a database that already contains newer migrations.
func newTestDBAtVersion(t testing.TB, target int) *DBWrapper {
	t.Helper()
	logger.InitLogger("error")
	dsn := buildDSN(filepath.Join(t.TempDir(), "prior.db"), connPragmas)
	writer, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	writer.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = writer.Close() })

	_, err = writer.Exec(`CREATE TABLE schema_migrations (
		version INTEGER PRIMARY KEY,
		applied_at TEXT NOT NULL DEFAULT (datetime('now'))
	)`)
	require.NoError(t, err)
	entries, err := migrationsFS.ReadDir("migrations")
	require.NoError(t, err)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".up.sql") {
			continue
		}
		var version int
		_, err := fmt.Sscanf(entry.Name(), "%06d_", &version)
		require.NoError(t, err)
		if version > target {
			continue
		}
		data, err := migrationsFS.ReadFile("migrations/" + entry.Name())
		require.NoError(t, err)
		_, err = writer.Exec(string(data))
		require.NoError(t, err)
		_, err = writer.Exec("INSERT INTO schema_migrations (version) VALUES (?)", version)
		require.NoError(t, err)
	}
	var version int
	require.NoError(t, writer.QueryRow("SELECT MAX(version) FROM schema_migrations").Scan(&version))
	require.Equal(t, target, version)
	reader, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close() })
	return NewDBWrapper(writer, reader).(*DBWrapper)
}

const indexedRunCountQuery = "SELECT COUNT(*) FROM workflow_runs WHERE status = ?"

func workflowRunCountPlan(t testing.TB, db *DBWrapper) string {
	t.Helper()
	rows, err := db.readDB.Query("EXPLAIN QUERY PLAN "+indexedRunCountQuery, models.JobStatusInProgress)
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
	return strings.Join(plan, "; ")
}

func seedRunCountHistory(t testing.TB, db *DBWrapper) {
	t.Helper()
	// Bounded, deterministic scratch fixture: nearly all retained runs
	// have completed, as in a mature dashboard's current-count query.
	_, err := db.writeDB.Exec(`
		WITH RECURSIVE fixture(id) AS (
			SELECT 1 UNION ALL SELECT id + 1 FROM fixture WHERE id < 43000
		)
		INSERT INTO workflow_runs (id, name, status, repository, created_at)
		SELECT id, 'fixture', CASE WHEN id = 43000 THEN 'in_progress' ELSE 'completed' END,
		       'fixture/repo', '2026-12-22T00:00:00Z'
		FROM fixture`)
	require.NoError(t, err)
}

func TestWorkflowRunStatusIndexMigrationPreservesCountsAndEvidence(t *testing.T) {
	db := newTestDBAtVersion(t, 16)
	seedRunCountHistory(t, db)
	ctx := context.Background()
	now := time.Now().UTC()
	_, err := db.StoreCheckRunObservation(ctx, verificationFixture(41), "retained", now.Add(-2*time.Hour))
	require.NoError(t, err)
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	candidates, err := db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now, 0, upper, 1, true)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	expectedSnapshot := resultForCandidate(candidates[0], now)
	stored, err := db.StoreExternalCheckVerification(ctx, candidates[0], expectedSnapshot)
	require.NoError(t, err)
	require.True(t, stored)

	before, err := db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, before.RunningRuns)
	require.Contains(t, workflowRunCountPlan(t, db), "SCAN workflow_runs")
	require.NoError(t, RunMigrations(db.writeDB))
	require.NoError(t, RunMigrations(db.writeDB))
	var version, total int
	require.NoError(t, db.readDB.QueryRow("SELECT MAX(version) FROM schema_migrations").Scan(&version))
	require.Equal(t, 18, version)
	plan := workflowRunCountPlan(t, db)
	t.Log("v17 plan:", plan)
	require.Contains(t, plan, "USING COVERING INDEX idx_workflow_runs_status")
	after, err := db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, before.RunningRuns, after.RunningRuns)
	require.Equal(t, before.QueuedRuns, after.QueuedRuns)
	require.Equal(t, before.RunningJobs, after.RunningJobs)
	require.Equal(t, before.QueuedJobs, after.QueuedJobs)
	require.NoError(t, db.readDB.QueryRow("SELECT COUNT(*) FROM workflow_runs").Scan(&total))
	require.Equal(t, 43000, total)
	actual, err := db.GetExternalCheckVerification(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, expectedSnapshot, actual)

	// Qualify the exact down migration on scratch state only. The rollback
	// removes the added index, not rows, prior tables, or verification data.
	down18, err := os.ReadFile("migrations/000018_durable_webhook_receipts.down.sql")
	require.NoError(t, err)
	_, err = db.writeDB.Exec(string(down18))
	require.NoError(t, err)
	_, err = db.writeDB.Exec("DELETE FROM schema_migrations WHERE version=18")
	require.NoError(t, err)
	down, err := os.ReadFile("migrations/000017_workflow_run_status_index.down.sql")
	require.NoError(t, err)
	_, err = db.writeDB.Exec(string(down))
	require.NoError(t, err)
	_, err = db.writeDB.Exec("DELETE FROM schema_migrations WHERE version = 17")
	require.NoError(t, err)
	var indexes int
	require.NoError(t, db.readDB.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_workflow_runs_status'").Scan(&indexes))
	require.Zero(t, indexes)
	require.Contains(t, workflowRunCountPlan(t, db), "SCAN workflow_runs")
	rolledBack, err := db.ObserveJobCounts(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, rolledBack.RunningRuns)
	require.NoError(t, db.readDB.QueryRow("SELECT COUNT(*) FROM workflow_runs").Scan(&total))
	require.Equal(t, 43000, total)
	actual, err = db.GetExternalCheckVerification(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, expectedSnapshot, actual)
	require.NoError(t, RunMigrations(db.writeDB))
	require.NoError(t, db.readDB.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_workflow_runs_status'").Scan(&indexes))
	require.Equal(t, 1, indexes)
	require.Contains(t, workflowRunCountPlan(t, db), "USING COVERING INDEX idx_workflow_runs_status")
}

func BenchmarkWorkflowRunCountIndex(b *testing.B) {
	for _, indexed := range []bool{false, true} {
		name := "before"
		if indexed {
			name = "after"
		}
		b.Run(name, func(b *testing.B) {
			db := newTestDBAtVersion(b, 16)
			seedRunCountHistory(b, db)
			if indexed {
				require.NoError(b, RunMigrations(db.writeDB))
			}
			ctx := context.Background()
			// Measure the entire production count-observation statement and
			// gate, not merely an index-only synthetic SELECT.
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				counts, err := db.ObserveJobCounts(ctx)
				if err != nil || counts.RunningRuns != 1 || counts.QueuedRuns != 0 {
					b.Fatalf("unexpected count observation: %+v, %v", counts, err)
				}
			}
		})
	}
}
