package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/internal/services"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"go.uber.org/zap"
)

type WorkflowRunHandler struct {
	db            database.DatabaseInterface
	refreshCounts func()
}

func NewWorkflowRunHandler(db database.DatabaseInterface) *WorkflowRunHandler {
	return &WorkflowRunHandler{db: db}
}

func (h *WorkflowRunHandler) GetEventType() string {
	return "workflow_run"
}

func (h *WorkflowRunHandler) HandleEvent(eventData []byte, sequence *models.EventSequence) error {
	return h.HandleEventContext(context.Background(), eventData, sequence)
}

func (h *WorkflowRunHandler) HandleEventContext(ctx context.Context, eventData []byte, sequence *models.EventSequence) error {
	_, err := h.handleEventWithMutation(ctx, eventData, sequence, false)
	return err
}

// The optional proof capability lives on the actual database implementation.
// Existing interface implementations/mocks retain the previous bool API.
// Callers without the private live-admission proof can never get an alert.
type trackedRunMutator interface {
	MutateWorkflowRunForDelivery(context.Context, models.WorkflowRun, time.Time, string) (database.RunMutationResult, error)
}

func (h *WorkflowRunHandler) handleEventWithMutation(ctx context.Context, eventData []byte, sequence *models.EventSequence, needProof bool) (database.RunMutationResult, error) {
	var event models.WorkflowRunEvent
	if err := json.Unmarshal(eventData, &event); err != nil {
		logger.Logger.Error("Failed to parse workflow_run JSON payload",
			zap.Error(err),
			zap.String("delivery_id", sequence.DeliveryID),
			zap.String("event_id", sequence.EventID))
		logger.Logger.Debug("Raw event data",
			zap.ByteString("data", eventData),
			zap.String("delivery_id", sequence.DeliveryID))
		return database.RunMutationResult{}, fmt.Errorf("invalid JSON payload: %v: %w", err, services.ErrPermanent)
	}

	event.WorkflowRun.Status = models.JobStatus(event.Action)
	event.WorkflowRun.RepositoryName = event.Repository.Name

	// Reject unknown statuses up-front (see WorkflowJobHandler.HandleEvent for
	// the rationale). Permanent error — do not spill / retry.
	if _, ok := models.RunStatusPriority(event.WorkflowRun.Status); !ok {
		logger.Logger.Warn("Unknown workflow_run action; refusing to upsert",
			zap.String("action", event.Action),
			zap.Int64("run_id", event.WorkflowRun.ID),
			zap.String("delivery_id", sequence.DeliveryID))
		return database.RunMutationResult{}, nil
	}

	logger.Logger.Info("Processing workflow run event",
		zap.String("action", event.Action),
		zap.Int64("run_id", event.WorkflowRun.ID),
		zap.String("repository", event.WorkflowRun.RepositoryName),
		zap.String("delivery_id", sequence.DeliveryID),
		zap.Time("event_timestamp", sequence.Timestamp),
		zap.Time("received_at", sequence.ReceivedAt))

	// Store run data in database with atomicity checks
	var mutation database.RunMutationResult
	var err error
	if db, ok := h.db.(trackedRunMutator); needProof && ok {
		mutation, err = db.MutateWorkflowRunForDelivery(ctx, event.WorkflowRun, sequence.Timestamp, sequence.DeliveryID)
	} else {
		mutation.Changed, err = h.db.AddOrUpdateRunForDelivery(ctx, event.WorkflowRun, sequence.Timestamp, sequence.DeliveryID)
	}
	if err != nil {
		logger.Logger.Error("Error saving run to database",
			zap.Error(err),
			zap.String("delivery_id", sequence.DeliveryID),
			zap.Int64("run_id", event.WorkflowRun.ID))
		return database.RunMutationResult{}, fmt.Errorf("failed to save workflow run: %w", err)
	}

	// If the run was not updated due to atomicity constraints, skip further processing
	if !mutation.Changed {
		logger.Logger.Info("Skipping older event for run that already reached terminal state",
			zap.Int64("run_id", event.WorkflowRun.ID),
			zap.String("incoming_status", string(event.WorkflowRun.Status)),
			zap.Time("event_timestamp", sequence.Timestamp),
			zap.String("delivery_id", sequence.DeliveryID))
		return mutation, nil
	}

	if h.refreshCounts != nil {
		h.refreshCounts()
	}

	// Send SSE event for workflow run update
	SendWorkflowUpdate(models.WorkflowUpdateEvent{
		Type:        "run",
		Action:      event.Action,
		ID:          event.WorkflowRun.ID,
		Status:      string(event.WorkflowRun.Status),
		Timestamp:   time.Now().Format(time.RFC3339),
		WorkflowRun: event.WorkflowRun,
	})

	logger.Logger.Debug("Event handled successfully", zap.String("event_type", h.GetEventType()))
	return mutation, nil
}

func (h *WorkflowRunHandler) ExtractEventTimestamp(eventData []byte) (time.Time, error) {
	var event models.WorkflowRunEvent
	if err := json.Unmarshal(eventData, &event); err != nil {
		return time.Time{}, fmt.Errorf("failed to parse workflow_run JSON payload: %w", err)
	}

	return event.WorkflowRun.CreatedAt, nil
}

func (h *WorkflowRunHandler) ExtractOrderingKey(eventData []byte) (string, error) {
	var event models.WorkflowRunEvent
	if err := json.Unmarshal(eventData, &event); err != nil {
		return "", fmt.Errorf("failed to parse workflow_run JSON payload: %w", err)
	}

	return fmt.Sprintf("run_%d", event.WorkflowRun.ID), nil
}

func (h *WorkflowRunHandler) GetStatusPriority(eventData []byte) (int, error) {
	var event models.WorkflowRunEvent
	if err := json.Unmarshal(eventData, &event); err != nil {
		return 0, fmt.Errorf("failed to parse workflow_run JSON payload: %w", err)
	}

	prio, ok := models.RunStatusPriority(models.JobStatus(event.Action))
	if !ok {
		logger.Logger.Warn("Unknown run status", zap.String("status", event.Action))
		return 0, nil
	}
	return prio, nil
}
