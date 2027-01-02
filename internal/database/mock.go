package database

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/mock"
)

type MockDatabase struct {
	mock.Mock
}

func (m *MockDatabase) StopExternalQueries() {}

func (m *MockDatabase) GetWorkflowRunsPaginated(ctx context.Context, page int, limit int, repo string, status string) ([]models.WorkflowRun, int, error) {
	args := m.Called(ctx, page, limit, repo)
	return args.Get(0).([]models.WorkflowRun), args.Int(1), args.Error(2)
}

func (m *MockDatabase) AddOrUpdateJob(ctx context.Context, workflowJob models.WorkflowJob, eventTimestamp time.Time) (bool, error) {
	args := m.Called(ctx, workflowJob, eventTimestamp)
	return args.Bool(0), args.Error(1)
}

func (m *MockDatabase) MutateWorkflowJob(ctx context.Context, workflowJob models.WorkflowJob, eventTimestamp time.Time) (JobMutationResult, error) {
	args := m.Called(ctx, workflowJob, eventTimestamp)
	return args.Get(0).(JobMutationResult), args.Error(1)
}

func (m *MockDatabase) AddOrUpdateRun(ctx context.Context, workflowRun models.WorkflowRun, eventTimestamp time.Time) (bool, error) {
	args := m.Called(ctx, workflowRun, eventTimestamp)
	return args.Bool(0), args.Error(1)
}

func (m *MockDatabase) GetWorkflowJobsByRunID(ctx context.Context, runID int64) ([]models.WorkflowJob, error) {
	args := m.Called(ctx, runID)
	return args.Get(0).([]models.WorkflowJob), args.Error(1)
}

func (m *MockDatabase) CleanupOldData(ctx context.Context, retentionPeriod time.Duration) (int64, int64, int64, error) {
	args := m.Called(ctx, retentionPeriod)
	return args.Get(0).(int64), args.Get(1).(int64), args.Get(2).(int64), args.Error(3)
}

func (m *MockDatabase) GetWorkflowJobByID(ctx context.Context, jobID int64) (models.WorkflowJob, error) {
	args := m.Called(ctx, jobID)
	return args.Get(0).(models.WorkflowJob), args.Error(1)
}

func (m *MockDatabase) StoreWebhookEvent(ctx context.Context, event *models.OrderedEvent) error {
	args := m.Called(ctx, event)
	return args.Error(0)
}

func (m *MockDatabase) StoreWebhookEvents(ctx context.Context, events []*models.OrderedEvent) error {
	args := m.Called(ctx, events)
	return args.Error(0)
}

func (m *MockDatabase) GetPendingEventsGrouped(ctx context.Context, limit int) ([]*models.OrderedEvent, error) {
	args := m.Called(ctx, limit)
	return args.Get(0).([]*models.OrderedEvent), args.Error(1)
}

func (m *MockDatabase) GetPendingEventsByAge(ctx context.Context, maxAge time.Duration, limit int) ([]*models.OrderedEvent, error) {
	args := m.Called(ctx, maxAge, limit)
	return args.Get(0).([]*models.OrderedEvent), args.Error(1)
}

func (m *MockDatabase) MarkEventProcessed(ctx context.Context, deliveryID string) error {
	args := m.Called(ctx, deliveryID)
	return args.Error(0)
}

func (m *MockDatabase) MarkEventFailed(ctx context.Context, deliveryID string, reason WebhookFailureReason) error {
	args := m.Called(ctx, deliveryID, reason)
	return args.Error(0)
}

func (m *MockDatabase) GetCurrentJobCounts(ctx context.Context) (int, int, error) {
	args := m.Called(ctx)
	return args.Int(0), args.Int(1), args.Error(2)
}

func (m *MockDatabase) ObserveJobCounts(ctx context.Context) (models.MetricsUpdateEvent, error) {
	args := m.Called(ctx)
	return args.Get(0).(models.MetricsUpdateEvent), args.Error(1)
}

func (m *MockDatabase) InsertMetricsSnapshot(ctx context.Context, running, queued int) error {
	args := m.Called(ctx, running, queued)
	return args.Error(0)
}

func (m *MockDatabase) GetMetricsHistory(ctx context.Context, since time.Duration) ([]models.MetricsSnapshot, error) {
	args := m.Called(ctx, since)
	return args.Get(0).([]models.MetricsSnapshot), args.Error(1)
}

func (m *MockDatabase) GetMetricsSummary(ctx context.Context, since time.Duration) (map[string]float64, models.MetricsUpdateEvent, error) {
	args := m.Called(ctx, since)
	return args.Get(0).(map[string]float64), args.Get(1).(models.MetricsUpdateEvent), args.Error(2)
}

func (m *MockDatabase) GetFailureAnalytics(ctx context.Context, since time.Duration, repo string) (*models.FailureAnalytics, error) {
	args := m.Called(ctx, since, repo)
	return args.Get(0).(*models.FailureAnalytics), args.Error(1)
}

func (m *MockDatabase) GetFailureTrend(ctx context.Context, since time.Duration, repo string) ([]models.FailureTrendPoint, error) {
	args := m.Called(ctx, since, repo)
	return args.Get(0).([]models.FailureTrendPoint), args.Error(1)
}

func (m *MockDatabase) GetLabelDemandSummary(ctx context.Context, since time.Duration, repo string) ([]models.LabelDemandSummary, error) {
	args := m.Called(ctx, since, repo)
	return args.Get(0).([]models.LabelDemandSummary), args.Error(1)
}

func (m *MockDatabase) GetLabelDemandTrend(ctx context.Context, since time.Duration, repo string) ([]models.LabelDemandTrendPoint, error) {
	args := m.Called(ctx, since, repo)
	return args.Get(0).([]models.LabelDemandTrendPoint), args.Error(1)
}

func (m *MockDatabase) GetCurrentJobCountsByLabel(ctx context.Context) ([]LabelJobCount, error) {
	args := m.Called(ctx)
	return args.Get(0).([]LabelJobCount), args.Error(1)
}

func (m *MockDatabase) GetRepositories(ctx context.Context) ([]string, error) {
	args := m.Called(ctx)
	return args.Get(0).([]string), args.Error(1)
}

func (m *MockDatabase) CleanupStaleJobs(ctx context.Context, threshold time.Duration) (int64, error) {
	args := m.Called(ctx, threshold)
	return args.Get(0).(int64), args.Error(1)
}

// RunReconciliationUpperID returns the configured mock scan bound and error.
func (m *MockDatabase) RunReconciliationUpperID(ctx context.Context) (int64, error) {
	args := m.Called(ctx)
	return args.Get(0).(int64), args.Error(1)
}

// ListRunReconciliationCandidates returns the configured mock candidate page
// and error for the supplied cutoff, scan bounds, and limit.
func (m *MockDatabase) ListRunReconciliationCandidates(ctx context.Context, cutoff time.Time, afterID, throughID int64, limit int) ([]RunReconciliationCandidate, error) {
	args := m.Called(ctx, cutoff, afterID, throughID, limit)
	return args.Get(0).([]RunReconciliationCandidate), args.Error(1)
}

// CompleteReconciledRun returns the configured mock guarded-write result and
// error for the supplied candidate and authoritative completion data.
func (m *MockDatabase) CompleteReconciledRun(ctx context.Context, candidate RunReconciliationCandidate, run models.WorkflowRun) (bool, error) {
	args := m.Called(ctx, candidate, run)
	return args.Bool(0), args.Error(1)
}

func (m *MockDatabase) JobReconciliationUpperID(ctx context.Context) (int64, error) {
	args := m.Called(ctx)
	return args.Get(0).(int64), args.Error(1)
}

func (m *MockDatabase) ListJobReconciliationCandidates(ctx context.Context, cutoff time.Time, afterID, throughID int64, limit int) ([]JobReconciliationCandidate, error) {
	args := m.Called(ctx, cutoff, afterID, throughID, limit)
	return args.Get(0).([]JobReconciliationCandidate), args.Error(1)
}

func (m *MockDatabase) CompleteReconciledJob(ctx context.Context, candidate JobReconciliationCandidate, job models.WorkflowJob) (bool, error) {
	args := m.Called(ctx, candidate, job)
	return args.Bool(0), args.Error(1)
}

// StoreCheckRunObservation returns the configured result of an observation insert.
func (m *MockDatabase) StoreCheckRunObservation(ctx context.Context, event models.CheckRunEvent, deliveryID string, receivedAt time.Time) (bool, error) {
	args := m.Called(ctx, event, deliveryID, receivedAt)
	return args.Bool(0), args.Error(1)
}

// ListCheckRunObservations returns the configured observation page and error.
func (m *MockDatabase) ListCheckRunObservations(ctx context.Context, repositoryID, checkRunID, afterID int64, limit int) ([]models.CheckRunObservation, error) {
	args := m.Called(ctx, repositoryID, checkRunID, afterID, limit)
	return args.Get(0).([]models.CheckRunObservation), args.Error(1)
}

// GetCheckRunState returns the configured observed state and error.
func (m *MockDatabase) GetCheckRunState(ctx context.Context, repositoryID, checkRunID int64) (models.CheckRunState, error) {
	args := m.Called(ctx, repositoryID, checkRunID)
	return args.Get(0).(models.CheckRunState), args.Error(1)
}

func (m *MockDatabase) ExternalCheckVerificationUpperID(ctx context.Context) (int64, error) {
	args := m.Called(ctx)
	id, _ := args.Get(0).(int64)
	return id, args.Error(1)
}

func (m *MockDatabase) ListExternalCheckScheduledCandidates(ctx context.Context, cutoff, reverifyBefore time.Time, afterID, throughID int64, limit int, excludeNative bool, policy ExternalCheckVerificationSchedule) ([]ExternalCheckVerificationCandidate, error) {
	args := m.Called(ctx, cutoff, reverifyBefore, afterID, throughID, limit, excludeNative, policy)
	candidates, _ := args.Get(0).([]ExternalCheckVerificationCandidate)
	return candidates, args.Error(1)
}

func (m *MockDatabase) ListExternalCheckVerificationCandidates(ctx context.Context, cutoff, reverifyBefore time.Time, afterID, throughID int64, limit int, excludeNative bool) ([]ExternalCheckVerificationCandidate, error) {
	args := m.Called(ctx, cutoff, reverifyBefore, afterID, throughID, limit, excludeNative)
	candidates, _ := args.Get(0).([]ExternalCheckVerificationCandidate)
	return candidates, args.Error(1)
}

func (m *MockDatabase) StoreExternalCheckVerification(ctx context.Context, candidate ExternalCheckVerificationCandidate, verification models.ExternalCheckVerification) (bool, error) {
	args := m.Called(ctx, candidate, verification)
	return args.Bool(0), args.Error(1)
}

func (m *MockDatabase) GetExternalCheckVerification(ctx context.Context, repositoryID, checkRunID int64) (models.ExternalCheckVerification, error) {
	args := m.Called(ctx, repositoryID, checkRunID)
	verification, _ := args.Get(0).(models.ExternalCheckVerification)
	return verification, args.Error(1)
}

// ListCheckRunStates returns the configured representative observation page.
func (m *MockDatabase) ListCheckRunStates(ctx context.Context, filter models.CheckRunFilter) ([]models.CheckRunState, error) {
	args := m.Called(ctx, filter)
	states, _ := args.Get(0).([]models.CheckRunState)
	return states, args.Error(1)
}

// GetCheckRunOptions returns the configured filter choices and error.
func (m *MockDatabase) GetCheckRunOptions(ctx context.Context) (models.CheckRunOptions, error) {
	args := m.Called(ctx)
	return args.Get(0).(models.CheckRunOptions), args.Error(1)
}

// StoreCommitStatusObservation returns the configured insert result.
func (m *MockDatabase) StoreCommitStatusObservation(ctx context.Context, event models.CommitStatusEvent, deliveryID string, receivedAt time.Time) (bool, error) {
	args := m.Called(ctx, event, deliveryID, receivedAt)
	return args.Bool(0), args.Error(1)
}

// ListCommitStatusStates returns the configured page and error.
func (m *MockDatabase) ListCommitStatusStates(ctx context.Context, filter models.CommitStatusFilter) ([]models.CommitStatusState, error) {
	args := m.Called(ctx, filter)
	states, _ := args.Get(0).([]models.CommitStatusState)
	return states, args.Error(1)
}

func (m *MockDatabase) StoreReviewActivity(ctx context.Context, activity models.ReviewActivity, deliveryID string) (bool, error) {
	args := m.Called(ctx, activity, deliveryID)
	return args.Bool(0), args.Error(1)
}

func (m *MockDatabase) ListReviewActivity(ctx context.Context, beforeID int64, limit int) ([]models.ReviewActivity, error) {
	args := m.Called(ctx, beforeID, limit)
	result, _ := args.Get(0).([]models.ReviewActivity)
	return result, args.Error(1)
}

func (m *MockDatabase) SummarizeExternalChecks(ctx context.Context, repositoryID, appID int64, excludeNative bool, cutoff time.Time) (ExternalCheckSummary, error) {
	args := m.Called(ctx, repositoryID, appID, excludeNative, cutoff)
	summary, _ := args.Get(0).(ExternalCheckSummary)
	return summary, args.Error(1)
}

func (m *MockDatabase) GetExternalCheckHistory(ctx context.Context, repositoryID, appID int64, excludeNative bool, from, until time.Time, bucket time.Duration) (ExternalCheckHistory, error) {
	args := m.Called(ctx, repositoryID, appID, excludeNative, from, until, bucket)
	history, _ := args.Get(0).(ExternalCheckHistory)
	return history, args.Error(1)
}

func (m *MockDatabase) SummarizeCommitStatuses(ctx context.Context, repositoryID int64, contextName string, cutoff time.Time) (CommitStatusSummary, error) {
	args := m.Called(ctx, repositoryID, contextName, cutoff)
	summary, _ := args.Get(0).(CommitStatusSummary)
	return summary, args.Error(1)
}

func (m *MockDatabase) SummarizeReviewActivity(ctx context.Context, from, until time.Time) (ReviewActivitySummary, error) {
	args := m.Called(ctx, from, until)
	summary, _ := args.Get(0).(ReviewActivitySummary)
	return summary, args.Error(1)
}

func (m *MockDatabase) CachedExternalCheckSummary(ctx context.Context, repositoryID, appID int64, excludeNative bool, maxAge time.Duration) (ExternalCheckSummary, error) {
	args := m.Called(ctx, repositoryID, appID, excludeNative, maxAge)
	summary, _ := args.Get(0).(ExternalCheckSummary)
	return summary, args.Error(1)
}

func (m *MockDatabase) CachedExternalCheckSummaryWithVerification(ctx context.Context, repositoryID, appID int64, excludeNative bool, maxAge, verificationAge time.Duration) (ExternalCheckSummary, error) {
	args := m.Called(ctx, repositoryID, appID, excludeNative, maxAge, verificationAge)
	summary, _ := args.Get(0).(ExternalCheckSummary)
	return summary, args.Error(1)
}

func (m *MockDatabase) DeferEventRetry(ctx context.Context, deliveryID string, retryAt time.Time) error {
	args := m.Called(ctx, deliveryID, retryAt)
	return args.Error(0)
}

func (m *MockDatabase) AdmitWebhookEvent(ctx context.Context, event *models.OrderedEvent, fingerprint [sha256.Size]byte) (AdmissionOutcome, error) {
	args := m.Called(ctx, event, fingerprint)
	return args.Get(0).(AdmissionOutcome), args.Error(1)
}

// These mocks model domain mutations only. Real SQLite receipt/effect
// behavior is exercised in the signed admission integration tests.
func (m *MockDatabase) MutateWorkflowJobForDelivery(ctx context.Context, workflowJob models.WorkflowJob, eventTimestamp time.Time, deliveryID string) (JobMutationResult, error) {
	return m.MutateWorkflowJob(ctx, workflowJob, eventTimestamp)
}
func (m *MockDatabase) AddOrUpdateRunForDelivery(ctx context.Context, workflowRun models.WorkflowRun, eventTimestamp time.Time, deliveryID string) (bool, error) {
	return m.AddOrUpdateRun(ctx, workflowRun, eventTimestamp)
}

func (m *MockDatabase) WebhookAdmissionUsage(ctx context.Context) (WebhookAdmissionUsage, error) {
	args := m.Called(ctx)
	return args.Get(0).(WebhookAdmissionUsage), args.Error(1)
}

func (m *MockDatabase) WebhookAdmissionDiagnostics(ctx context.Context) (WebhookAdmissionDiagnostics, error) {
	a := m.Called(ctx)
	return a.Get(0).(WebhookAdmissionDiagnostics), a.Error(1)
}
func (m *MockDatabase) ExpireManagedFailedPayloads(ctx context.Context, now time.Time, limit int) (int, error) {
	a := m.Called(ctx, now, limit)
	return a.Int(0), a.Error(1)
}
