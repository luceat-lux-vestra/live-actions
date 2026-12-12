package database

import (
	"context"
	"time"

	"github.com/gateixeira/live-actions/models"
)

// RunReconciliationCandidate is a snapshot of a nonterminal run. The raw
// timestamp is retained for a compare-and-set write after network I/O.
type RunReconciliationCandidate struct {
	ID         int64
	RunAttempt int64
	Repository string
	HTMLURL    string
	Status     models.JobStatus
	UpdatedRaw string
	CreatedRaw string
	ObservedAt time.Time
}

// RunReconciliationUpperID captures the finite upper bound for a scan.
func (db *DBWrapper) RunReconciliationUpperID(ctx context.Context) (int64, error) {
	var id int64
	err := db.readDB.QueryRowContext(ctx, "SELECT COALESCE(MAX(id), 0) FROM workflow_runs").Scan(&id)
	return id, err
}

// ListRunReconciliationCandidates returns at most limit aged nonterminal runs
// in ascending ID order, within the interval (afterID, throughID]. The age
// cutoff uses the stored update timestamp or falls back to the creation time.
// Each candidate retains the snapshot needed for a guarded completion write.
func (db *DBWrapper) ListRunReconciliationCandidates(ctx context.Context, cutoff time.Time, afterID, throughID int64, limit int) ([]RunReconciliationCandidate, error) {
	rows, err := db.readDB.QueryContext(ctx, `
		SELECT id, COALESCE(html_url, ''), status, COALESCE(updated_at, ''), created_at, run_attempt, COALESCE(repository, '')
		FROM workflow_runs
		WHERE id > ? AND id <= ? AND status IN ('requested', 'in_progress')
		  AND julianday(COALESCE(NULLIF(updated_at, ''), created_at)) <= julianday(?)
		ORDER BY id LIMIT ?`, afterID, throughID, cutoff.UTC().Format(time.RFC3339), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var candidates []RunReconciliationCandidate
	for rows.Next() {
		var candidate RunReconciliationCandidate
		if err := rows.Scan(&candidate.ID, &candidate.HTMLURL, &candidate.Status, &candidate.UpdatedRaw, &candidate.CreatedRaw, &candidate.RunAttempt, &candidate.Repository); err != nil {
			return nil, err
		}
		raw := candidate.UpdatedRaw
		if raw == "" {
			raw = candidate.CreatedRaw
		}
		candidate.ObservedAt = parseTime(raw)
		candidates = append(candidates, candidate)
	}
	return candidates, rows.Err()
}

// CompleteReconciledRun applies an authoritative completion only to the
// selected, unchanged nonterminal snapshot. Older attempts cannot overwrite
// newer ones; an unknown response cannot overwrite a known attempt.
func (db *DBWrapper) CompleteReconciledRun(ctx context.Context, candidate RunReconciliationCandidate, run models.WorkflowRun) (bool, error) {
	if run.ID != candidate.ID || run.Status != models.JobStatusCompleted ||
		run.RunAttempt < candidate.RunAttempt || run.Conclusion == "" ||
		run.UpdatedAt.IsZero() || candidate.ObservedAt.IsZero() || run.UpdatedAt.Before(candidate.ObservedAt) {
		return false, nil
	}
	result, err := db.writeDB.ExecContext(ctx, `
		UPDATE workflow_runs
		SET status = 'completed', conclusion = ?, updated_at = ?,
		    run_started_at = CASE WHEN run_attempt > 0 AND ? > run_attempt THEN ? ELSE COALESCE(?, run_started_at) END,
		    run_attempt = ?, repository = COALESCE(NULLIF(?, ''), repository),
		    html_url = COALESCE(NULLIF(?, ''), html_url)
		WHERE id = ? AND status = ? AND status IN ('requested', 'in_progress')
		  AND COALESCE(updated_at, '') = ? AND created_at = ?
		  AND COALESCE(html_url, '') = ? AND run_attempt = ?
		  AND COALESCE(repository, '') = ?`,
		run.Conclusion, run.UpdatedAt.UTC().Format(time.RFC3339),
		run.RunAttempt, formatNullableTime(run.RunStartedAt.UTC()), formatNullableTime(run.RunStartedAt.UTC()),
		run.RunAttempt, run.RepositoryName, run.HtmlUrl,
		candidate.ID, candidate.Status, candidate.UpdatedRaw, candidate.CreatedRaw, candidate.HTMLURL,
		candidate.RunAttempt, candidate.Repository)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count > 0, err
}
