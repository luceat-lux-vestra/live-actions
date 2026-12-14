package services

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"go.uber.org/zap"
)

type jobReconciliationStore interface {
	JobReconciliationUpperID(context.Context) (int64, error)
	ListJobReconciliationCandidates(context.Context, time.Time, int64, int64, int) ([]database.JobReconciliationCandidate, error)
	CompleteReconciledJob(context.Context, database.JobReconciliationCandidate, models.WorkflowJob) (bool, error)
}

// A single worker serializes both scans and shares one rate-limit backoff.
func (r *RunReconciler) sweepAll(ctx context.Context) {
	if ctx.Err() != nil || time.Now().Before(r.retryAt) {
		return
	}
	// Alternate first access to the shared request budget after backoff.
	if r.jobFirst {
		r.sweepJobs(ctx)
		r.sweep(ctx)
	} else {
		r.sweep(ctx)
		r.sweepJobs(ctx)
	}
	r.jobFirst = !r.jobFirst
}

func (r *RunReconciler) jobEndpoint(c database.JobReconciliationCandidate) (string, error) {
	u, err := url.Parse(c.HTMLURL)
	if err != nil || u.Scheme != "https" || normalizeReconciliationHost(u) != r.host || u.User != nil {
		return "", fmt.Errorf("job URL does not match configured GitHub host")
	}
	parts := strings.Split(strings.TrimPrefix(u.Path, "/"), "/")
	if len(parts) != 7 || parts[2] != "actions" || parts[3] != "runs" || parts[5] != "job" ||
		parts[4] != strconv.FormatInt(c.RunID, 10) || parts[6] != strconv.FormatInt(c.ID, 10) ||
		!repositorySegment.MatchString(parts[0]) || !repositorySegment.MatchString(parts[1]) ||
		parts[0] == "." || parts[0] == ".." || parts[1] == "." || parts[1] == ".." {
		return "", fmt.Errorf("invalid workflow job URL")
	}
	return r.apiBase + "/repos/" + parts[0] + "/" + parts[1] + "/actions/jobs/" + parts[6], nil
}

func (r *RunReconciler) sweepJobs(ctx context.Context) {
	if r.jobStore == nil || ctx.Err() != nil || time.Now().Before(r.retryAt) {
		return
	}
	if r.jobUpperID == 0 {
		upperID, err := r.jobStore.JobReconciliationUpperID(ctx)
		if err != nil {
			logger.Logger.Warn("Failed to capture job reconciliation scan bound", zap.Error(err))
			return
		}
		if upperID == 0 {
			return
		}
		r.jobUpperID = upperID
	}
	candidates, err := r.jobStore.ListJobReconciliationCandidates(ctx, time.Now().Add(-r.minAge), r.jobCursor, r.jobUpperID, reconciliationBatchSize)
	if err != nil {
		logger.Logger.Warn("Failed to select jobs for reconciliation", zap.Error(err))
		return
	}
	for _, c := range candidates {
		if ctx.Err() != nil {
			return
		}
		if err := r.reconcileJob(ctx, c); err != nil {
			logger.Logger.Warn("Workflow job reconciliation failed", zap.Int64("job_id", c.ID), zap.Error(err))
		}
		if time.Now().Before(r.retryAt) {
			return
		}
		r.jobCursor = c.ID
	}
	if len(candidates) < reconciliationBatchSize || r.jobCursor >= r.jobUpperID {
		r.jobCursor, r.jobUpperID = 0, 0
	}
}

func (r *RunReconciler) reconcileJob(ctx context.Context, c database.JobReconciliationCandidate) error {
	endpoint, err := r.jobEndpoint(c)
	if err != nil {
		return err
	}
	body, err := r.fetchReconciliation(ctx, endpoint)
	if err != nil {
		return err
	}
	var job models.WorkflowJob
	if err := json.Unmarshal(body, &job); err != nil {
		return fmt.Errorf("invalid GitHub workflow job response: %w", err)
	}
	if job.ID != c.ID || job.RunID != c.RunID || job.RunAttempt <= 0 ||
		(c.RunAttempt > 0 && job.RunAttempt != c.RunAttempt) {
		return fmt.Errorf("GitHub response job identity mismatch")
	}
	if job.Status != models.JobStatusCompleted {
		return nil
	}
	if strings.TrimSpace(job.Conclusion) == "" || job.CompletedAt.IsZero() ||
		(!job.StartedAt.IsZero() && job.CompletedAt.Before(job.StartedAt)) {
		return fmt.Errorf("completed GitHub job missing valid conclusion or timing")
	}
	changed, err := r.jobStore.CompleteReconciledJob(ctx, c, job)
	if err != nil {
		return err
	}
	if changed {
		logger.Logger.Info("Reconciled missing workflow job completion", zap.Int64("job_id", c.ID))
		if r.notify != nil {
			// Notify only the committed lifecycle identity; consumers refetch.
			r.notify(models.WorkflowUpdateEvent{
				Type: "job", Action: "completed", ID: c.ID,
				Status: "completed", Timestamp: time.Now().UTC().Format(time.RFC3339),
			})
		}
	}
	return nil
}
