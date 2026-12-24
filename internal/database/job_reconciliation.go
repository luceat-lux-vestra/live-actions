package database

import (
	"context"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/models"
)

// JobReconciliationCandidate retains the selected row's identity and
// lifecycle evidence for a compare-and-set after the network request.
type JobReconciliationCandidate struct {
	ID           int64
	RunID        int64
	RunAttempt   int64
	Status       models.JobStatus
	HTMLURL      string
	ParentURL    string
	CreatedRaw   string
	StartedRaw   string
	CompletedRaw string
	UpdatedRaw   string
	Conclusion   string
}

func (db *DBWrapper) JobReconciliationUpperID(ctx context.Context) (int64, error) {
	var id int64
	err := db.readDB.QueryRowContext(ctx, "SELECT COALESCE(MAX(id), 0) FROM workflow_jobs").Scan(&id)
	return id, err
}

// Scan all supported aged nonterminal jobs and locally inferred stale jobs. Do not
// require a parent run: the run event may itself be missing.
func (db *DBWrapper) ListJobReconciliationCandidates(ctx context.Context, cutoff time.Time, afterID, throughID int64, limit int) ([]JobReconciliationCandidate, error) {
	rows, err := db.readDB.QueryContext(ctx, `
		SELECT id, run_id, run_attempt, status, COALESCE(html_url, ''), created_at,
		       COALESCE((SELECT html_url FROM workflow_runs WHERE id = workflow_jobs.run_id), ''),
		       COALESCE(started_at, ''), COALESCE(completed_at, ''), COALESCE(updated_at, ''), COALESCE(conclusion, '')
		FROM workflow_jobs
		WHERE id > ? AND id <= ? AND status IN ('waiting', 'requested', 'queued', 'in_progress', 'stale')
		  AND (status = 'stale' OR julianday(COALESCE(NULLIF(updated_at, ''), NULLIF(started_at, ''), created_at)) <= julianday(?))
		ORDER BY id LIMIT ?`, afterID, throughID, cutoff.UTC().Format(time.RFC3339), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var candidates []JobReconciliationCandidate
	for rows.Next() {
		var c JobReconciliationCandidate
		if err := rows.Scan(&c.ID, &c.RunID, &c.RunAttempt, &c.Status, &c.HTMLURL, &c.CreatedRaw,
			&c.ParentURL, &c.StartedRaw, &c.CompletedRaw, &c.UpdatedRaw, &c.Conclusion); err != nil {
			return nil, err
		}
		candidates = append(candidates, c)
	}
	return candidates, rows.Err()
}

func validJobCompletion(job models.WorkflowJob, storedCreated, storedStart time.Time) bool {
	start := job.StartedAt
	if start.IsZero() {
		start = storedStart
	}
	return job.Status == models.JobStatusCompleted && strings.TrimSpace(job.Conclusion) != "" &&
		!job.CompletedAt.IsZero() && (start.IsZero() || !job.CompletedAt.Before(start)) &&
		(storedCreated.IsZero() || (!job.CompletedAt.Before(storedCreated) &&
			(start.IsZero() || !start.Before(storedCreated))))
}

// The local update time is not a GitHub event timestamp. In particular, a
// stale cleanup may have happened long after the actual job completed.
const completeJobSQL = `UPDATE workflow_jobs
	SET status = 'completed', conclusion = ?, started_at = COALESCE(?, started_at),
	    completed_at = ?, run_attempt = ?, updated_at = datetime('now')`

func (db *DBWrapper) CompleteReconciledJob(ctx context.Context, candidate JobReconciliationCandidate, job models.WorkflowJob) (bool, error) {
	if job.ID != candidate.ID || job.RunID != candidate.RunID || job.RunAttempt < 0 ||
		(candidate.RunAttempt > 0 && job.RunAttempt > 0 && job.RunAttempt != candidate.RunAttempt) ||
		!validJobCompletion(job, parseTime(candidate.CreatedRaw), parseTime(candidate.StartedRaw)) {
		return false, nil
	}
	// The exact job ID identifies one attempt. An omitted attempt is not
	// contradictory evidence and must not erase or invent attempt metadata.
	if job.RunAttempt == 0 {
		job.RunAttempt = candidate.RunAttempt
	}
	result, err := db.writeDB.ExecContext(ctx, completeJobSQL+`
		WHERE id = ? AND run_id = ? AND run_attempt = ? AND status = ?
		  AND status IN ('waiting', 'requested', 'queued', 'in_progress', 'stale')
		  AND COALESCE(html_url, '') = ? AND created_at = ?
		  AND COALESCE(started_at, '') = ? AND COALESCE(completed_at, '') = ?
		  AND COALESCE(updated_at, '') = ? AND COALESCE(conclusion, '') = ?
		  AND (COALESCE(html_url, '') <> '' OR
		       COALESCE((SELECT html_url FROM workflow_runs WHERE id = workflow_jobs.run_id), '') = ?)`,
		job.Conclusion, formatNullableTime(job.StartedAt.UTC()), formatNullableTime(job.CompletedAt.UTC()), job.RunAttempt,
		candidate.ID, candidate.RunID, candidate.RunAttempt, candidate.Status, candidate.HTMLURL, candidate.CreatedRaw,
		candidate.StartedRaw, candidate.CompletedRaw, candidate.UpdatedRaw, candidate.Conclusion, candidate.ParentURL)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count > 0, err
}
