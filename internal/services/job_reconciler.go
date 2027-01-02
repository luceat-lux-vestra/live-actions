package services

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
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
	r.sweepExternalChecks(ctx)
}

// Browser links identify the repository, but legacy links do not always
// encode the run or REST job ID. Validate the response against stored IDs.
func (r *RunReconciler) jobEndpoint(c database.JobReconciliationCandidate) (string, error) {
	if c.ID <= 0 || c.RunID <= 0 {
		return "", fmt.Errorf("invalid workflow job identity")
	}
	if c.HTMLURL == "" {
		runEndpoint, err := r.endpoint(database.RunReconciliationCandidate{ID: c.RunID, HTMLURL: c.ParentURL})
		if err != nil {
			return "", err
		}
		return strings.TrimSuffix(runEndpoint, "/runs/"+strconv.FormatInt(c.RunID, 10)) + "/jobs/" + strconv.FormatInt(c.ID, 10), nil
	}
	u, err := url.Parse(c.HTMLURL)
	if err != nil || u.Scheme != "https" || normalizeReconciliationHost(u) != r.host || u.User != nil {
		return "", fmt.Errorf("job URL does not match configured GitHub host")
	}
	parts := strings.Split(strings.TrimPrefix(u.Path, "/"), "/")
	if len(parts) < 2 || !repositorySegment.MatchString(parts[0]) || !repositorySegment.MatchString(parts[1]) ||
		parts[0] == "." || parts[0] == ".." || parts[1] == "." || parts[1] == ".." {
		return "", fmt.Errorf("invalid workflow job repository")
	}
	path := parts[2:]
	// Older workflow_job payloads use /runs/{jobID}?check_suite_focus=true.
	// The short browser path lacks a parent run ID; the REST response must
	// still match both stored identities before any write.
	if len(path) == 2 && path[0] == "runs" {
		browserID, err := strconv.ParseInt(path[1], 10, 64)
		if err != nil || browserID <= 0 || path[1] != strconv.FormatInt(browserID, 10) {
			return "", fmt.Errorf("invalid workflow job link identity")
		}
		return r.apiBase + "/repos/" + parts[0] + "/" + parts[1] + "/actions/jobs/" + strconv.FormatInt(c.ID, 10), nil
	}
	if len(path) == 5 && path[0] == "actions" {
		path = path[1:]
	}
	if len(path) != 4 || path[0] != "runs" || path[1] != strconv.FormatInt(c.RunID, 10) ||
		(path[2] != "job" && path[2] != "jobs") {
		return "", fmt.Errorf("invalid workflow job URL")
	}
	browserID, err := strconv.ParseInt(path[3], 10, 64)
	if err != nil || browserID <= 0 || path[3] != strconv.FormatInt(browserID, 10) ||
		(path[2] == "job" && browserID != c.ID) {
		return "", fmt.Errorf("invalid workflow job link identity")
	}
	return r.apiBase + "/repos/" + parts[0] + "/" + parts[1] + "/actions/jobs/" + strconv.FormatInt(c.ID, 10), nil
}

const (
	missingJobCooldown = time.Hour
	maxMissingJobCache = 1024
)

type missingJobLookup struct {
	candidate database.JobReconciliationCandidate
	until     time.Time
}

// The single worker owns this bounded in-memory cache. A changed snapshot
// immediately invalidates a negative result; otherwise retry after one hour.
func (r *RunReconciler) skipMissingJob(c database.JobReconciliationCandidate, now time.Time) bool {
	entry, ok := r.jobMissing[c.ID]
	if !ok {
		return false
	}
	if entry.candidate != c || !now.Before(entry.until) {
		delete(r.jobMissing, c.ID)
		return false
	}
	return true
}

func (r *RunReconciler) rememberMissingJob(c database.JobReconciliationCandidate, now time.Time) {
	if r.jobMissing == nil {
		r.jobMissing = make(map[int64]missingJobLookup)
	}
	if len(r.jobMissing) >= maxMissingJobCache {
		var oldestID int64
		var oldest time.Time
		for id, entry := range r.jobMissing {
			if oldest.IsZero() || entry.until.Before(oldest) {
				oldestID, oldest = id, entry.until
			}
		}
		delete(r.jobMissing, oldestID)
	}
	r.jobMissing[c.ID] = missingJobLookup{candidate: c, until: now.Add(missingJobCooldown)}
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
	if r.skipMissingJob(c, time.Now()) {
		return nil
	}
	endpoint, err := r.jobEndpoint(c)
	if err != nil {
		return err
	}
	body, err := r.fetchReconciliation(ctx, endpoint)
	if err != nil {
		var statusErr *reconciliationHTTPError
		if errors.As(err, &statusErr) && statusErr.status == http.StatusNotFound {
			r.rememberMissingJob(c, time.Now())
		}
		return err
	}
	var job models.WorkflowJob
	if err := json.Unmarshal(body, &job); err != nil {
		return fmt.Errorf("invalid GitHub workflow job response: %w", err)
	}
	if job.ID != c.ID || job.RunID != c.RunID || job.RunAttempt < 0 ||
		(c.RunAttempt > 0 && job.RunAttempt > 0 && job.RunAttempt != c.RunAttempt) {
		return fmt.Errorf("GitHub response job identity mismatch")
	}
	if job.Status != models.JobStatusCompleted {
		return nil
	}
	if strings.TrimSpace(job.Conclusion) == "" || job.CompletedAt.IsZero() ||
		(!job.StartedAt.IsZero() && job.CompletedAt.Before(job.StartedAt)) {
		return fmt.Errorf("completed GitHub job missing valid conclusion or timing")
	}
	// REST identifies the job by its immutable ID. A missing attempt is
	// not a different identity; preserve the stored value without guessing.
	if job.RunAttempt == 0 {
		job.RunAttempt = c.RunAttempt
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
