package database

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"sync"
	"time"

	"github.com/gateixeira/live-actions/models"
)

// JobMutationResult describes a committed job write. A metadata-only write
// has Changed=true and LifecycleWrite=false.
type JobMutationResult struct {
	Changed        bool
	LifecycleWrite bool
	PreviousStatus models.JobStatus
}

// RunMutationResult distinguishes an actual committed lifecycle transition
// from an attempt-only enrichment, an ignored transition, and an untracked
// programmatic write. Notification callers must require both proof fields.
type RunMutationResult struct {
	Changed               bool
	NativeEffectCommitted bool
	NewTerminalMutation   bool
}

// DatabaseInterface defines the contract for database operations
type DatabaseInterface interface {
	// StopExternalQueries cancels and joins cache-owned queries before closing the pools.
	StopExternalQueries()

	// Workflow Jobs
	AddOrUpdateJob(ctx context.Context, workflowJob models.WorkflowJob, eventTimestamp time.Time) (bool, error)
	MutateWorkflowJob(ctx context.Context, workflowJob models.WorkflowJob, eventTimestamp time.Time) (JobMutationResult, error)
	MutateWorkflowJobForDelivery(ctx context.Context, workflowJob models.WorkflowJob, eventTimestamp time.Time, deliveryID string) (JobMutationResult, error)
	GetWorkflowJobByID(ctx context.Context, jobID int64) (models.WorkflowJob, error)
	GetWorkflowJobsByRunID(ctx context.Context, runID int64) ([]models.WorkflowJob, error)
	GetCurrentJobCounts(ctx context.Context) (int, int, error)
	ObserveJobCounts(ctx context.Context) (models.MetricsUpdateEvent, error)

	// Workflow Runs
	AddOrUpdateRun(ctx context.Context, workflowRun models.WorkflowRun, eventTimestamp time.Time) (bool, error)
	AddOrUpdateRunForDelivery(ctx context.Context, workflowRun models.WorkflowRun, eventTimestamp time.Time, deliveryID string) (bool, error)
	GetWorkflowRunsPaginated(ctx context.Context, page int, limit int, repo string, status string) ([]models.WorkflowRun, int, error)

	// Optional workflow run reconciliation
	// RunReconciliationUpperID captures the maximum run ID for a bounded scan.
	RunReconciliationUpperID(ctx context.Context) (int64, error)
	// ListRunReconciliationCandidates selects aged nonterminal snapshots in ID order.
	ListRunReconciliationCandidates(ctx context.Context, cutoff time.Time, afterID, throughID int64, limit int) ([]RunReconciliationCandidate, error)
	// CompleteReconciledRun applies a confirmed completion only to an unchanged snapshot.
	CompleteReconciledRun(ctx context.Context, candidate RunReconciliationCandidate, run models.WorkflowRun) (bool, error)

	// Optional workflow job reconciliation shares the run reconciler's API budget.
	JobReconciliationUpperID(ctx context.Context) (int64, error)
	ListJobReconciliationCandidates(ctx context.Context, cutoff time.Time, afterID, throughID int64, limit int) ([]JobReconciliationCandidate, error)
	CompleteReconciledJob(ctx context.Context, candidate JobReconciliationCandidate, job models.WorkflowJob) (bool, error)

	// External check observations
	StoreCheckRunObservation(ctx context.Context, event models.CheckRunEvent, deliveryID string, receivedAt time.Time) (bool, error)
	ListCheckRunObservations(ctx context.Context, repositoryID, checkRunID, afterID int64, limit int) ([]models.CheckRunObservation, error)

	// GetCheckRunState returns the strongest observed state, not an authoritative live status.
	GetCheckRunState(ctx context.Context, repositoryID, checkRunID int64) (models.CheckRunState, error)
	// Optional external verification is separate from raw observations.
	ExternalCheckVerificationUpperID(ctx context.Context) (int64, error)
	ListExternalCheckVerificationCandidates(ctx context.Context, cutoff, reverifyBefore time.Time, afterID, throughID int64, limit int, excludeNative bool) ([]ExternalCheckVerificationCandidate, error)
	ListExternalCheckScheduledCandidates(ctx context.Context, cutoff, reverifyBefore time.Time, afterID, throughID int64, limit int, excludeNative bool, policy ExternalCheckVerificationSchedule) ([]ExternalCheckVerificationCandidate, error)
	StoreExternalCheckVerification(ctx context.Context, candidate ExternalCheckVerificationCandidate, verification models.ExternalCheckVerification) (bool, error)
	// GetExternalCheckVerification returns a separate API snapshot, if its
	// source revision still matches the retained webhook observations.
	GetExternalCheckVerification(ctx context.Context, repositoryID, checkRunID int64) (models.ExternalCheckVerification, error)

	// ListCheckRunStates returns a filtered page of representative observations.
	ListCheckRunStates(ctx context.Context, filter models.CheckRunFilter) ([]models.CheckRunState, error)

	// SummarizeExternalChecks counts retained check identities in the selected scope.
	SummarizeExternalChecks(ctx context.Context, repositoryID, appID int64, excludeNative bool, cutoff time.Time) (ExternalCheckSummary, error)
	CachedExternalCheckSummary(ctx context.Context, repositoryID, appID int64, excludeNative bool, maxAge time.Duration) (ExternalCheckSummary, error)
	CachedExternalCheckSummaryWithVerification(ctx context.Context, repositoryID, appID int64, excludeNative bool, maxAge, verificationAge time.Duration) (ExternalCheckSummary, error)

	// GetExternalCheckHistory returns period-bounded observed completion statistics.
	GetExternalCheckHistory(ctx context.Context, repositoryID, appID int64, excludeNative bool, from, until time.Time, bucket time.Duration) (ExternalCheckHistory, error)

	// GetCheckRunOptions discovers retained repository and provider identities.
	GetCheckRunOptions(ctx context.Context) (models.CheckRunOptions, error)

	// Legacy commit status observations
	StoreCommitStatusObservation(ctx context.Context, event models.CommitStatusEvent, deliveryID string, receivedAt time.Time) (bool, error)
	ListCommitStatusStates(ctx context.Context, filter models.CommitStatusFilter) ([]models.CommitStatusState, error)

	SummarizeCommitStatuses(ctx context.Context, repositoryID int64, contextName string, cutoff time.Time) (CommitStatusSummary, error)
	SummarizeReviewActivity(ctx context.Context, from, until time.Time) (ReviewActivitySummary, error)

	// Classified review activity
	StoreReviewActivity(ctx context.Context, activity models.ReviewActivity, deliveryID string) (bool, error)
	ListReviewActivity(ctx context.Context, beforeID int64, limit int) ([]models.ReviewActivity, error)

	// Metrics Snapshots
	InsertMetricsSnapshot(ctx context.Context, running, queued int) error
	GetMetricsHistory(ctx context.Context, since time.Duration) ([]models.MetricsSnapshot, error)
	GetMetricsSummary(ctx context.Context, since time.Duration) (map[string]float64, models.MetricsUpdateEvent, error)

	// Webhook Events
	WebhookAdmissionUsage(ctx context.Context) (WebhookAdmissionUsage, error)
	WebhookAdmissionDiagnostics(ctx context.Context) (WebhookAdmissionDiagnostics, error)
	ExpireManagedFailedPayloads(ctx context.Context, now time.Time, limit int) (int, error)
	AdmitWebhookEvent(ctx context.Context, event *models.OrderedEvent, fingerprint [sha256.Size]byte) (AdmissionOutcome, error)
	StoreWebhookEvent(ctx context.Context, event *models.OrderedEvent) error
	StoreWebhookEvents(ctx context.Context, events []*models.OrderedEvent) error
	GetPendingEventsGrouped(ctx context.Context, limit int) ([]*models.OrderedEvent, error)
	GetPendingEventsByAge(ctx context.Context, maxAge time.Duration, limit int) ([]*models.OrderedEvent, error)
	MarkEventProcessed(ctx context.Context, deliveryID string) error
	MarkEventFailed(ctx context.Context, deliveryID string, reason WebhookFailureReason) error
	DeferEventRetry(ctx context.Context, deliveryID string, retryAt time.Time) error

	// Cleanup
	CleanupOldData(ctx context.Context, retentionPeriod time.Duration) (int64, int64, int64, error)
	CleanupStaleJobs(ctx context.Context, threshold time.Duration) (int64, error)

	// Repositories
	GetRepositories(ctx context.Context) ([]string, error)

	// Failure Analytics
	GetFailureAnalytics(ctx context.Context, since time.Duration, repo string) (*models.FailureAnalytics, error)
	GetFailureTrend(ctx context.Context, since time.Duration, repo string) ([]models.FailureTrendPoint, error)

	// Label Demand
	GetLabelDemandSummary(ctx context.Context, since time.Duration, repo string) ([]models.LabelDemandSummary, error)
	GetLabelDemandTrend(ctx context.Context, since time.Duration, repo string) ([]models.LabelDemandTrendPoint, error)
	GetCurrentJobCountsByLabel(ctx context.Context) ([]LabelJobCount, error)
}

// DBWrapper wraps separate read and write *sql.DB handles to the same SQLite
// file and implements DatabaseInterface. Splitting the pools lets WAL readers
// run concurrently with the (single) writer instead of being serialized
// behind it.
type DBWrapper struct {
	writeDB              *sql.DB
	readDB               *sql.DB
	checkOptions         checkOptionsCache
	checkSummary         externalSummaryCache
	countObservationOnce sync.Once
	countObservationGate chan struct{}
	countRevision        int64
}

// NewDBWrapper creates a new DBWrapper instance backed by separate write and
// read connection pools. Both handles must point at the same database file.
func NewDBWrapper(writeDB, readDB *sql.DB) DatabaseInterface {
	return &DBWrapper{writeDB: writeDB, readDB: readDB}
}

// StopExternalQueries is idempotent; the server owns the cache lifetime.
func (db *DBWrapper) StopExternalQueries() {
	db.checkOptions.stop()
	db.checkSummary.stop()
}
