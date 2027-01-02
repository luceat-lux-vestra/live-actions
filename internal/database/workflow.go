package database

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"go.uber.org/zap"
)

// labelsToJSON converts a string slice to a JSON string for storage
func labelsToJSON(labels []string) string {
	if labels == nil {
		labels = []string{}
	}
	b, _ := json.Marshal(labels)
	return string(b)
}

// labelsFromJSON converts a JSON string back to a string slice
func labelsFromJSON(s string) []string {
	var labels []string
	if s == "" {
		return []string{}
	}
	if err := json.Unmarshal([]byte(s), &labels); err != nil {
		logger.Logger.Warn("Failed to parse labels JSON", zap.String("input", s), zap.Error(err))
		return []string{}
	}
	if labels == nil {
		return []string{}
	}
	return labels
}

// AddOrUpdateJob adds or updates a workflow job, enforcing the lifecycle
// transition rules so the typed-table write is order-independent. Returns
// (updated, error) where updated indicates whether the row was actually
// changed; a rejected transition (e.g. a late lower-priority event) returns
// (false, nil), not an error.
//
// Transition rules:
//   - existing absent: insert
//   - incoming status unknown: reject (false, nil)
//   - existing terminal AND incoming status equals existing: idempotent no-op
//     (false, nil); the row is already at the right final state
//   - existing terminal AND incoming status differs: reject (false, nil) so a
//     late `cancelled` cannot overwrite a recorded `completed` and vice versa
//   - existing non-terminal AND incoming priority < existing priority:
//     reject (false, nil), preserving lifecycle monotonicity
//   - otherwise: apply the upsert
//
// `eventTimestamp` is currently informational; ordering is decided by
// status priority, not wall-clock timestamps.
func (db *DBWrapper) AddOrUpdateJob(ctx context.Context, workflowJob models.WorkflowJob, eventTimestamp time.Time) (bool, error) {
	result, err := db.MutateWorkflowJob(ctx, workflowJob, eventTimestamp)
	return result.Changed, err
}

// MutateWorkflowJob returns the state observed by the write transaction,
// distinguishing attempt-only enrichment from lifecycle writes.
func (db *DBWrapper) MutateWorkflowJob(ctx context.Context, workflowJob models.WorkflowJob, eventTimestamp time.Time) (JobMutationResult, error) {
	return db.MutateWorkflowJobForDelivery(ctx, workflowJob, eventTimestamp, "")
}

// MutateWorkflowJobForDelivery prevents repeating the exact native effect of
// an admitted GUID when a process stopped before terminal receipt completion.
func (db *DBWrapper) MutateWorkflowJobForDelivery(ctx context.Context, workflowJob models.WorkflowJob, eventTimestamp time.Time, deliveryID string) (JobMutationResult, error) {
	incomingPrio, ok := models.JobStatusPriority(workflowJob.Status)
	if !ok || workflowJob.RunAttempt < 0 {
		// Defence in depth: handlers reject unknown statuses up-front, but
		// callers (tests, future code paths) might not.
		return JobMutationResult{}, nil
	}

	tx, err := db.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return JobMutationResult{}, fmt.Errorf("failed to start transaction: %w", err)
	}

	defer func() { _ = tx.Rollback() }()
	tracked, committed, err := nativeMutationReceipt(ctx, tx, deliveryID, "workflow_job", fmt.Sprintf("job_%d", workflowJob.ID))
	if err != nil {
		return JobMutationResult{}, err
	}
	if committed {
		return JobMutationResult{}, nil
	}

	var existingStatus, existingConclusion string
	var existingAttempt, existingRunID int64
	err = tx.QueryRowContext(ctx, `SELECT status, COALESCE(conclusion, ''), run_attempt, run_id FROM workflow_jobs WHERE id = ?`, workflowJob.ID).
		Scan(&existingStatus, &existingConclusion, &existingAttempt, &existingRunID)
	if err != nil && err != sql.ErrNoRows {
		_ = tx.Rollback()
		return JobMutationResult{}, fmt.Errorf("failed to load existing job status: %w", err)
	}

	if err == nil {
		// A job ID identifies one attempt. Conflicting explicit metadata
		// cannot replace its recorded identity or downgrade known evidence.
		if existingRunID != workflowJob.RunID || (existingAttempt > 0 && workflowJob.RunAttempt > 0 && existingAttempt != workflowJob.RunAttempt) {
			_ = tx.Rollback()
			logger.Logger.Warn("Conflicting workflow job identity; preserving stored metadata",
				zap.Int64("job_id", workflowJob.ID), zap.Int64("stored_run_id", existingRunID), zap.Int64("incoming_run_id", workflowJob.RunID),
				zap.Int64("stored_attempt", existingAttempt), zap.Int64("incoming_attempt", workflowJob.RunAttempt))
			return JobMutationResult{}, nil
		}
		if workflowJob.RunAttempt == 0 {
			workflowJob.RunAttempt = existingAttempt
		}
		existing := models.JobStatus(existingStatus)
		// Stale is a local timeout inference, not a GitHub conclusion.
		// Accept only a confirmed completion with valid timing, not a late
		// queued/running event. Preserve identity and unrelated metadata.
		if existing == models.JobStatusStale && workflowJob.Status == models.JobStatusCompleted {
			var createdRaw, startedRaw string
			if err := tx.QueryRowContext(ctx, "SELECT created_at, COALESCE(started_at, '') FROM workflow_jobs WHERE id = ?", workflowJob.ID).Scan(&createdRaw, &startedRaw); err != nil {
				_ = tx.Rollback()
				return JobMutationResult{}, err
			}
			if !validJobCompletion(workflowJob, parseTime(createdRaw), parseTime(startedRaw)) {
				_ = tx.Rollback()
				return JobMutationResult{}, nil
			}
			if _, err := tx.ExecContext(ctx, completeJobSQL+" WHERE id = ?",
				workflowJob.Conclusion, formatNullableTime(workflowJob.StartedAt),
				formatNullableTime(workflowJob.CompletedAt), workflowJob.RunAttempt, workflowJob.ID); err != nil {
				_ = tx.Rollback()
				return JobMutationResult{}, err
			}
			if err := commitNativeMutation(ctx, tx, deliveryID, tracked); err != nil {
				return JobMutationResult{}, err
			}
			return JobMutationResult{Changed: true, LifecycleWrite: true, PreviousStatus: existing}, nil
		}
		existingPrio, existingKnown := models.JobStatusPriority(existing)
		blocked := models.IsTerminalJobStatus(existing) || (existingKnown && incomingPrio < existingPrio)
		// The job ID and parent run identify the same job even when its
		// lifecycle event arrives late. Enrich only missing attempt metadata.
		// Conflicting terminal outcomes remain rejected.
		if blocked && existingAttempt == 0 && workflowJob.RunAttempt > 0 &&
			(!models.IsTerminalJobStatus(workflowJob.Status) ||
				(existing == workflowJob.Status && existingConclusion == workflowJob.Conclusion)) {
			if _, err := tx.ExecContext(ctx, "UPDATE workflow_jobs SET run_attempt = ? WHERE id = ?", workflowJob.RunAttempt, workflowJob.ID); err != nil {
				_ = tx.Rollback()
				return JobMutationResult{}, err
			}
			if err := commitNativeMutation(ctx, tx, deliveryID, tracked); err != nil {
				return JobMutationResult{}, err
			}
			return JobMutationResult{Changed: true, PreviousStatus: existing}, nil
		}
		switch {
		case models.IsTerminalJobStatus(existing) && existing == workflowJob.Status:
			// Idempotent replay of the final state — nothing to do.
			_ = tx.Rollback()
			return JobMutationResult{}, nil
		case models.IsTerminalJobStatus(existing):
			// Different terminal or any progression away from terminal:
			// reject so the historical record is preserved.
			_ = tx.Rollback()
			return JobMutationResult{}, nil
		case existingKnown && incomingPrio < existingPrio:
			// Older lifecycle event arriving late — drop it.
			_ = tx.Rollback()
			return JobMutationResult{}, nil
		}
	}

	_, err = tx.ExecContext(ctx,
		`INSERT INTO workflow_jobs (id, name, status, labels, html_url, conclusion, created_at, started_at, completed_at, updated_at, run_id, run_attempt)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'), ?, ?)
		ON CONFLICT (id) DO UPDATE SET
			name = excluded.name,
			status = excluded.status,
			labels = excluded.labels,
			html_url = excluded.html_url,
			conclusion = excluded.conclusion,
			created_at = excluded.created_at,
			started_at = excluded.started_at,
			completed_at = excluded.completed_at,
			updated_at = datetime('now'),
			run_id = excluded.run_id,
			run_attempt = excluded.run_attempt`,
		workflowJob.ID, string(workflowJob.Name), string(workflowJob.Status), labelsToJSON(workflowJob.Labels),
		workflowJob.HtmlUrl, string(workflowJob.Conclusion), formatNativeTime(workflowJob.CreatedAt), formatNullableTime(workflowJob.StartedAt), formatNullableTime(workflowJob.CompletedAt), workflowJob.RunID, workflowJob.RunAttempt,
	)

	if err != nil {
		_ = tx.Rollback()
		return JobMutationResult{}, fmt.Errorf("failed to execute upsert: %w", err)
	}

	if err = commitNativeMutation(ctx, tx, deliveryID, tracked); err != nil {
		return JobMutationResult{}, fmt.Errorf("failed to commit transaction: %w", err)
	}

	return JobMutationResult{Changed: true, LifecycleWrite: true, PreviousStatus: models.JobStatus(existingStatus)}, nil
}

// AddOrUpdateRun adds or updates a workflow run, enforcing the same
// lifecycle rules within one attempt. A higher known attempt supersedes an
// earlier attempt; missing attempt metadata must not overwrite a known attempt.
func (db *DBWrapper) AddOrUpdateRun(ctx context.Context, workflowRun models.WorkflowRun, eventTimestamp time.Time) (bool, error) {
	return db.AddOrUpdateRunForDelivery(ctx, workflowRun, eventTimestamp, "")
}

func (db *DBWrapper) AddOrUpdateRunForDelivery(ctx context.Context, workflowRun models.WorkflowRun, eventTimestamp time.Time, deliveryID string) (bool, error) {
	result, err := db.MutateWorkflowRunForDelivery(ctx, workflowRun, eventTimestamp, deliveryID)
	return result.Changed, err
}

// MutateWorkflowRunForDelivery reports proof only for an actual committed
// tracked native transition. The old bool API remains source-compatible.
func (db *DBWrapper) MutateWorkflowRunForDelivery(ctx context.Context, workflowRun models.WorkflowRun, eventTimestamp time.Time, deliveryID string) (RunMutationResult, error) {
	incomingPrio, ok := models.RunStatusPriority(workflowRun.Status)
	if !ok || workflowRun.RunAttempt < 0 {
		return RunMutationResult{}, nil
	}

	tx, err := db.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return RunMutationResult{}, fmt.Errorf("failed to start transaction: %w", err)
	}

	defer func() { _ = tx.Rollback() }()
	tracked, committed, err := nativeMutationReceipt(ctx, tx, deliveryID, "workflow_run", fmt.Sprintf("run_%d", workflowRun.ID))
	if err != nil {
		return RunMutationResult{}, err
	}
	if committed {
		return RunMutationResult{}, nil
	}

	var existingStatus, existingConclusion string
	var existingAttempt int64
	var existingUpdated, existingCreated sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT status, COALESCE(conclusion, ''), run_attempt, updated_at, created_at FROM workflow_runs WHERE id = ?`, workflowRun.ID).
		Scan(&existingStatus, &existingConclusion, &existingAttempt, &existingUpdated, &existingCreated)
	if err != nil && err != sql.ErrNoRows {
		_ = tx.Rollback()
		return RunMutationResult{}, fmt.Errorf("failed to load existing run status: %w", err)
	}

	newTerminal := err == sql.ErrNoRows && workflowRun.RunAttempt > 0 && workflowRun.Status == models.JobStatusCompleted
	if err == nil {
		existing := models.JobStatus(existingStatus)
		existingPrio, existingKnown := models.RunStatusPriority(existing)
		if workflowRun.RunAttempt < existingAttempt {
			_ = tx.Rollback()
			return RunMutationResult{}, nil
		}
		// Only matching terminal evidence at the same native update instant
		// can establish attempt 1 on a migrated terminal row. Never rewrite
		// the historical outcome or times while enriching that metadata.
		recordedUpdate := parseTime(existingUpdated.String)
		if existingAttempt == 0 && workflowRun.RunAttempt == 1 &&
			models.IsTerminalRunStatus(existing) && existing == workflowRun.Status &&
			existingConclusion == workflowRun.Conclusion && !recordedUpdate.IsZero() &&
			workflowRun.UpdatedAt.Equal(recordedUpdate) {
			if _, err := tx.ExecContext(ctx, "UPDATE workflow_runs SET run_attempt = 1 WHERE id = ?", workflowRun.ID); err != nil {
				_ = tx.Rollback()
				return RunMutationResult{}, err
			}
			err := commitNativeMutation(ctx, tx, deliveryID, tracked)
			return RunMutationResult{Changed: true, NativeEffectCommitted: tracked && err == nil}, err
		}
		newAttempt := existingAttempt > 0 && workflowRun.RunAttempt > existingAttempt
		if existingAttempt == 0 && workflowRun.RunAttempt > 0 {
			// Legacy rows have no attempt evidence. An explicit older event cannot
			// establish the latest attempt; reopening requires a strictly newer
			// native timestamp and an explicit rerun number.
			observed := parseTime(existingUpdated.String)
			if observed.IsZero() {
				observed = parseTime(existingCreated.String)
			}
			if !observed.IsZero() && (workflowRun.UpdatedAt.IsZero() || workflowRun.UpdatedAt.Before(observed)) {
				_ = tx.Rollback()
				return RunMutationResult{}, nil
			}
			newAttempt = workflowRun.RunAttempt > 1 && !observed.IsZero() && workflowRun.UpdatedAt.After(observed)
		}
		if !newAttempt && (models.IsTerminalRunStatus(existing) || (existingKnown && incomingPrio < existingPrio)) {
			_ = tx.Rollback()
			return RunMutationResult{}, nil
		}
		// A legacy unknown attempt cannot prove a newly completed attempt.
		// A known new attempt, or transition from a known nonterminal state
		// within a known attempt, can. Reconciliation follows a separate API.
		newTerminal = workflowRun.Status == models.JobStatusCompleted && workflowRun.RunAttempt > 0 &&
			existingAttempt > 0 && existingKnown && (newAttempt || !models.IsTerminalRunStatus(existing))

	}

	_, err = tx.ExecContext(ctx,
		`INSERT INTO workflow_runs (id, name, status, repository,
		html_url, display_title, conclusion, created_at, run_started_at, updated_at, run_attempt)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET
			name = excluded.name,
			status = excluded.status,
			repository = excluded.repository,
			html_url = excluded.html_url,
			display_title = excluded.display_title,
			conclusion = excluded.conclusion,
			created_at = excluded.created_at,
			run_started_at = excluded.run_started_at,
			updated_at = excluded.updated_at,
			run_attempt = excluded.run_attempt`,
		workflowRun.ID, string(workflowRun.Name), string(workflowRun.Status), string(workflowRun.RepositoryName),
		string(workflowRun.HtmlUrl), string(workflowRun.DisplayTitle), string(workflowRun.Conclusion),
		formatNativeTime(workflowRun.CreatedAt), formatNullableTime(workflowRun.RunStartedAt), formatNullableTime(workflowRun.UpdatedAt), workflowRun.RunAttempt,
	)

	if err != nil {
		_ = tx.Rollback()
		return RunMutationResult{}, fmt.Errorf("failed to execute upsert: %w", err)
	}

	if err = commitNativeMutation(ctx, tx, deliveryID, tracked); err != nil {
		return RunMutationResult{}, fmt.Errorf("failed to commit transaction: %w", err)
	}

	return RunMutationResult{Changed: true, NativeEffectCommitted: tracked, NewTerminalMutation: newTerminal}, nil
}

// runJobStatusMatch is the shared attempt-aware predicate for job-level
// workflow filters and summary run counts.
const runJobStatusMatch = "workflow_jobs.run_id = workflow_runs.id AND workflow_jobs.status = ? AND (workflow_jobs.run_attempt = 0 OR workflow_jobs.run_attempt >= workflow_runs.run_attempt)"
const runHasJobStatus = "EXISTS (SELECT 1 FROM workflow_jobs WHERE " + runJobStatusMatch + ")"

// GetWorkflowRunsPaginated retrieves workflow runs with pagination support.
// If repo is non-empty, results are filtered to that repository.
// If status is non-empty, results are filtered to that status/conclusion.
// Order known creation instants newest first, with unknown legacy times last
// and stable ID ordering for equal or unknown instants.
func (db *DBWrapper) GetWorkflowRunsPaginated(ctx context.Context, page int, limit int, repo string, status string) ([]models.WorkflowRun, int, error) {
	offset := (page - 1) * limit

	where := "WHERE 1=1"
	var args []interface{}
	if repo != "" {
		where += " AND repository = ?"
		args = append(args, repo)
	}
	if status != "" {
		switch status {
		case string(models.JobStatusRequested), string(models.JobStatusInProgress), string(models.JobStatusCompleted):
			where += " AND status = ?"
			args = append(args, status)
		case "success", "failure", "cancelled", "action_required":
			where += " AND conclusion = ?"
			args = append(args, status)
		case string(models.JobStatusQueued), string(models.JobStatusStale):
			// Job-level statuses: find runs that have at least one job with this status
			where += " AND " + runHasJobStatus
			args = append(args, status)
		}
	}

	var totalCount int
	err := db.readDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM workflow_runs "+where, args...).Scan(&totalCount)
	if err != nil {
		if err == sql.ErrNoRows {
			return []models.WorkflowRun{}, 0, nil
		}
		return nil, 0, err
	}

	args = append(args, limit, offset)
	rows, err := db.readDB.QueryContext(ctx,
		"SELECT id, name, status, repository, html_url, display_title, conclusion, created_at, run_started_at, updated_at, run_attempt FROM workflow_runs "+where+" ORDER BY julianday(created_at) DESC, id DESC LIMIT ? OFFSET ?",
		args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var runs []models.WorkflowRun
	for rows.Next() {
		var run models.WorkflowRun
		var createdAt, startedAt, updatedAt sql.NullString
		if err := rows.Scan(&run.ID, &run.Name, &run.Status, &run.RepositoryName, &run.HtmlUrl, &run.DisplayTitle, &run.Conclusion, &createdAt, &startedAt, &updatedAt, &run.RunAttempt); err != nil {
			return nil, 0, err
		}
		run.CreatedAt = parseTime(createdAt.String)
		run.RunStartedAt = parseTime(startedAt.String)
		run.UpdatedAt = parseTime(updatedAt.String)
		runs = append(runs, run)
	}

	if err := rows.Err(); err != nil {
		return nil, 0, err
	}

	return runs, totalCount, nil
}

// GetRepositories returns the distinct list of repository names.
func (db *DBWrapper) GetRepositories(ctx context.Context) ([]string, error) {
	rows, err := db.readDB.QueryContext(ctx,
		"SELECT DISTINCT repository FROM workflow_runs WHERE repository != '' ORDER BY repository ASC")
	if err != nil {
		return nil, fmt.Errorf("failed to get repositories: %w", err)
	}
	defer rows.Close()

	var repos []string
	for rows.Next() {
		var repo string
		if err := rows.Scan(&repo); err != nil {
			return nil, fmt.Errorf("failed to scan repository: %w", err)
		}
		repos = append(repos, repo)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if repos == nil {
		repos = []string{}
	}
	return repos, nil
}

// Within each run attempt, sort by known creation instants, then by ID.
// Keep the attempt precedence even when legacy timestamps are unparseable.
func (db *DBWrapper) GetWorkflowJobsByRunID(ctx context.Context, runID int64) ([]models.WorkflowJob, error) {
	rows, err := db.readDB.QueryContext(ctx, "SELECT id, name, run_id, status, labels, html_url, conclusion, created_at, started_at, completed_at, run_attempt FROM workflow_jobs WHERE run_id = ? ORDER BY run_attempt DESC, julianday(created_at) DESC, id DESC", runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jobs []models.WorkflowJob
	for rows.Next() {
		var job models.WorkflowJob
		var labelsJSON string
		var createdAt string
		var htmlUrl sql.NullString
		var startedAt, completedAt sql.NullString
		if err := rows.Scan(&job.ID, &job.Name, &job.RunID, &job.Status, &labelsJSON, &htmlUrl, &job.Conclusion, &createdAt, &startedAt, &completedAt, &job.RunAttempt); err != nil {
			return nil, err
		}
		job.Labels = labelsFromJSON(labelsJSON)
		job.HtmlUrl = htmlUrl.String
		job.CreatedAt = parseTime(createdAt)
		job.StartedAt = parseTime(startedAt.String)
		job.CompletedAt = parseTime(completedAt.String)
		jobs = append(jobs, job)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return jobs, nil
}

// GetWorkflowJobByID retrieves a single workflow job by its ID
func (db *DBWrapper) GetWorkflowJobByID(ctx context.Context, jobID int64) (models.WorkflowJob, error) {
	var job models.WorkflowJob
	var labelsJSON string
	var createdAt string
	var htmlUrl sql.NullString
	var startedAt, completedAt sql.NullString

	err := db.readDB.QueryRowContext(ctx, `
		SELECT id, name, run_id, status, labels, html_url, conclusion, 
			   created_at, started_at, completed_at, run_attempt
		FROM workflow_jobs 
		WHERE id = ?`, jobID).Scan(
		&job.ID, &job.Name, &job.RunID, &job.Status,
		&labelsJSON, &htmlUrl, &job.Conclusion, &createdAt,
		&startedAt, &completedAt, &job.RunAttempt)

	if err != nil {
		if err == sql.ErrNoRows {
			return models.WorkflowJob{Status: ""}, nil
		}
		return models.WorkflowJob{}, err
	}

	job.Labels = labelsFromJSON(labelsJSON)
	job.HtmlUrl = htmlUrl.String
	job.CreatedAt = parseTime(createdAt)
	job.StartedAt = parseTime(startedAt.String)
	job.CompletedAt = parseTime(completedAt.String)

	return job, nil
}

// CleanupOldData removes workflow runs and jobs older than the retention period
func (db *DBWrapper) CleanupOldData(ctx context.Context, retentionPeriod time.Duration) (int64, int64, int64, error) {
	cutoff := time.Now().Add(-retentionPeriod)
	cutoffTime := cutoff.Format(time.RFC3339)

	tx, err := db.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("failed to start transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	// Preserve jobs that started or finished recently even if their original
	// creation time predates the retention cutoff.
	jobResult, err := tx.ExecContext(ctx, `
		DELETE FROM workflow_jobs
		WHERE julianday(created_at) < julianday(?)
		  AND (started_at IS NULL OR started_at = '' OR julianday(started_at) < julianday(?))
		  AND (status = 'stale' OR completed_at IS NULL OR completed_at = '' OR julianday(completed_at) < julianday(?))`,
		cutoffTime, cutoffTime, cutoffTime)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("failed to delete old workflow jobs: %w", err)
	}

	deletedJobs, err := jobResult.RowsAffected()
	if err != nil {
		return 0, 0, 0, fmt.Errorf("failed to get affected jobs count: %w", err)
	}

	// A rerun retains the original creation time. Keep rows with recent
	// attempt activity, even when their original creation predates retention.
	runResult, err := tx.ExecContext(ctx, `
		DELETE FROM workflow_runs
		WHERE julianday(created_at) < julianday(?)
		  AND (updated_at IS NULL OR updated_at = '' OR julianday(updated_at) < julianday(?))
		  AND (run_started_at IS NULL OR run_started_at = '' OR julianday(run_started_at) < julianday(?))
		  AND NOT EXISTS (SELECT 1 FROM workflow_jobs WHERE workflow_jobs.run_id = workflow_runs.id)`,
		cutoffTime, cutoffTime, cutoffTime)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("failed to delete old workflow runs: %w", err)
	}

	deletedRuns, err := runResult.RowsAffected()
	if err != nil {
		return 0, 0, 0, fmt.Errorf("failed to get affected runs count: %w", err)
	}

	eventResult, err := tx.ExecContext(ctx, "DELETE FROM webhook_events WHERE status='processed' AND julianday(processed_at) < julianday(?)", cutoffTime)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("failed to delete old webhook events: %w", err)
	}

	deletedEvents, err := eventResult.RowsAffected()
	if err != nil {
		return 0, 0, 0, fmt.Errorf("failed to get affected events count: %w", err)
	}

	// Keep compact successful receipts for at least seven days, independently
	// of ordinary domain retention. Never age out pending/failed receipts.
	receiptCutoff := time.Now().UTC().Add(-max(retentionPeriod, 7*24*time.Hour))
	if _, err := tx.ExecContext(ctx, `DELETE FROM webhook_admission_receipts
        WHERE outcome='processed' AND julianday(terminal_at) < julianday(?)`, receiptCutoff.Format(time.RFC3339Nano)); err != nil {
		return 0, 0, 0, fmt.Errorf("failed to expire successful webhook receipts: %w", err)
	}

	// Expire whole check identities, never just their earlier evidence.
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM check_run_observations
		WHERE (repository_id, check_run_id) IN (
			SELECT repository_id, check_run_id
			FROM check_run_observations
			GROUP BY repository_id, check_run_id
			HAVING MAX(received_at_ms) < ?
		)`, cutoff.UnixMilli()); err != nil {
		return 0, 0, 0, fmt.Errorf("failed to delete old check observations: %w", err)
	}

	// Expire complete commit/context streams, preserving the selected latest
	// publication whenever any observation in the stream is still retained.
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM commit_status_observations
		WHERE (repository_id, commit_sha, context_key) IN (
			SELECT repository_id, commit_sha, context_key FROM commit_status_observations
			GROUP BY repository_id, commit_sha, context_key
			HAVING MAX(received_at_ms) < ?
		)`, cutoff.UnixMilli()); err != nil {
		return 0, 0, 0, fmt.Errorf("failed to delete old commit statuses: %w", err)
	}

	if _, err := tx.ExecContext(ctx, "DELETE FROM review_activity WHERE received_at_ms < ?", cutoff.UnixMilli()); err != nil {
		return 0, 0, 0, fmt.Errorf("failed to delete old review activity: %w", err)
	}

	// Clean up old metrics snapshots
	if _, err := tx.ExecContext(ctx, "DELETE FROM metrics_snapshots WHERE timestamp < ?", cutoff.UTC().Format("2006-01-02 15:04:05")); err != nil {
		return 0, 0, 0, fmt.Errorf("failed to delete old metrics snapshots: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return 0, 0, 0, fmt.Errorf("failed to commit cleanup transaction: %w", err)
	}
	committed = true
	db.checkSummary.invalidate()

	return deletedRuns, deletedJobs, deletedEvents, nil
}

// CleanupStaleJobs marks jobs stuck in 'queued' or 'in_progress' status
// for longer than the given threshold as 'stale'. This handles cases
// where webhook events were missed and jobs are left in a non-terminal state.
func (db *DBWrapper) CleanupStaleJobs(ctx context.Context, threshold time.Duration) (int64, error) {
	cutoffTime := time.Now().UTC().Add(-threshold).Format(time.RFC3339)

	result, err := db.writeDB.ExecContext(ctx, `
		UPDATE workflow_jobs
		SET status = 'stale', completed_at = CURRENT_TIMESTAMP
		WHERE status IN ('queued', 'in_progress')
		AND julianday(created_at) < julianday(?)`, cutoffTime)
	if err != nil {
		return 0, fmt.Errorf("failed to mark stale jobs: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get affected rows count: %w", err)
	}

	return affected, nil
}

// currentJobCountsProjection preserves the global job-count semantics used
// for gauges and history. Both count readers use the same bound statuses.
const currentJobCountsProjection = `
	(SELECT COUNT(*) FROM workflow_jobs WHERE status = ?),
	(SELECT COUNT(*) FROM workflow_jobs WHERE status = ?)`

func (db *DBWrapper) GetCurrentJobCounts(ctx context.Context) (int, int, error) {
	var running, queued int
	err := db.readDB.QueryRowContext(ctx,
		"SELECT "+currentJobCountsProjection,
		models.JobStatusInProgress, models.JobStatusQueued,
	).Scan(&running, &queued)
	if err != nil {
		return 0, 0, err
	}
	return running, queued, nil
}

// jobCountsEpoch identifies this server process, independent of its wall clock.
// A restarted server has a new epoch and can safely restart its revision counter.
var jobCountsEpoch = rand.Text()

// ObserveJobCounts serializes only the current-count read, not analytics or
// writes. Both REST and periodic SSE observations share this ordering, so a
// delayed response cannot overwrite a later observation of the database.
func (db *DBWrapper) ObserveJobCounts(ctx context.Context) (models.MetricsUpdateEvent, error) {
	db.countObservationOnce.Do(func() {
		db.countObservationGate = make(chan struct{}, 1)
	})
	select {
	case <-ctx.Done():
		return models.MetricsUpdateEvent{}, ctx.Err()
	case db.countObservationGate <- struct{}{}:
	}
	defer func() { <-db.countObservationGate }()
	if err := ctx.Err(); err != nil {
		return models.MetricsUpdateEvent{}, err
	}

	// A single SQLite statement observes all four counts in one snapshot.
	// Run counts match the global list filters, not the number of job rows.
	var counts models.MetricsUpdateEvent
	err := db.readDB.QueryRowContext(ctx,
		"SELECT "+currentJobCountsProjection+
			", (SELECT COUNT(*) FROM workflow_runs WHERE status = ?)"+
			", (SELECT COUNT(DISTINCT workflow_runs.id) FROM workflow_jobs JOIN workflow_runs ON "+runJobStatusMatch+")",
		models.JobStatusInProgress, models.JobStatusQueued,
		models.JobStatusInProgress, models.JobStatusQueued,
	).Scan(&counts.RunningJobs, &counts.QueuedJobs, &counts.RunningRuns, &counts.QueuedRuns)
	if err != nil {
		return models.MetricsUpdateEvent{}, err
	}
	db.countRevision++
	counts.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	counts.Epoch = jobCountsEpoch
	counts.Revision = db.countRevision
	return counts, nil
}

// formatNativeTime stores UTC when the instant fits RFC3339's four-digit
// year range. An accepted local offset may cross either boundary on UTC
// conversion; retain its representable provider form rather than losing
// the instant to an unparsable string. SQLite may leave such dates unknown.
func formatNativeTime(t time.Time) string {
	utc := t.UTC()
	if utc.Year() < 0 || utc.Year() > 9999 {
		return t.Format(time.RFC3339)
	}
	return utc.Format(time.RFC3339)
}

// Keep absent evidence NULL; otherwise preserve the native instant.
func formatNullableTime(t time.Time) interface{} {
	if t.IsZero() {
		return nil
	}
	return formatNativeTime(t)
}

// parseTime parses an RFC3339 string into time.Time, returning zero time on failure
func parseTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		// Try other formats
		t, err = time.Parse("2006-01-02 15:04:05-07:00", s)
		if err != nil {
			t, err = time.Parse("2006-01-02T15:04:05Z", s)
			if err != nil {
				logger.Logger.Warn("Failed to parse time string", zap.String("input", s), zap.Error(err))
				return time.Time{}
			}
		}
	}
	return t
}
