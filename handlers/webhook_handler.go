package handlers

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/internal/config"
	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/internal/services"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gateixeira/live-actions/pkg/metrics"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

type verifiedHTTPWebhookKey struct{}

const (
	GitHubSignatureHeader = "X-Hub-Signature-256"
	GitHubEventHeader     = "X-GitHub-Event"
	GitHubDeliveryHeader  = "X-GitHub-Delivery"
)

// ValidateGitHubWebhook middleware validates the GitHub webhook signature and event type
func ValidateGitHubWebhook(config *config.Config) gin.HandlerFunc {
	return func(c *gin.Context) {
		webhookSecret := config.Vars.WebhookSecret
		if webhookSecret == "" {
			logger.Logger.Error("WEBHOOK_SECRET is not configured, rejecting webhook")
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Webhook secret not configured"})
			c.Abort()
			return
		}

		signature := c.GetHeader(GitHubSignatureHeader)
		if signature == "" {
			logger.Logger.Error("Webhook validation failed: Missing X-Hub-Signature-256 header")
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Missing signature header"})
			c.Abort()
			return
		}

		signatureHash := signature
		if len(signature) > 7 && signature[0:7] == "sha256=" {
			signatureHash = signature[7:]
		}

		// Limit request body size to prevent memory exhaustion (10 MB)
		const maxBodySize = 10 * 1024 * 1024
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxBodySize)

		readStarted := time.Now()
		body, err := io.ReadAll(c.Request.Body)
		readDuration := time.Since(readStarted)
		if err != nil {
			recordWebhookBodyReadFailure(c.Request, err, len(body), readDuration)

			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "Request body too large"})
			} else {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to read request body"})
			}
			c.Abort()
			return
		}

		metrics.GetRegistry().WebhookBodyReadDurationSeconds.WithLabelValues("success").Observe(readDuration.Seconds())
		c.Request.Body = io.NopCloser(bytes.NewReader(body))

		mac := hmac.New(sha256.New, []byte(webhookSecret))
		mac.Write(body)
		expectedSignature := hex.EncodeToString(mac.Sum(nil))

		expectedBytes, err := hex.DecodeString(expectedSignature)
		if err != nil {
			logger.Logger.Error("Error decoding expected signature", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to validate signature"})
			c.Abort()
			return
		}

		receivedBytes, err := hex.DecodeString(signatureHash)
		if err != nil {
			logger.Logger.Error("Error decoding received signature", zap.Error(err))
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Invalid signature format"})
			c.Abort()
			return
		}

		if !hmac.Equal(expectedBytes, receivedBytes) {
			logger.Logger.Error("Webhook validation failed: Invalid signature")
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Invalid signature"})
			c.Abort()
			return
		}

		eventType := c.GetHeader(GitHubEventHeader)
		if eventType == "" {
			logger.Logger.Error("Missing event type header")
			c.JSON(http.StatusBadRequest, gin.H{"error": "Missing event type"})
			c.Abort()
			return
		}

		// Store event type in context for the handler
		c.Set("eventType", eventType)
		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), verifiedHTTPWebhookKey{}, true))
		c.Next()
	}
}

// IngestResult is the structured outcome of accepting one webhook delivery,
// independent of the transport (HTTP POST or WebSocket relay frame).
// `Status` mirrors the HTTP status code semantics so a transport can map
// it directly into its own response (HTTP status code, WS ack frame, etc.).
//   - 202: durably persisted pending work or synchronous metadata
//   - 200: ignored event
//   - 200: already processed delivery with matching fingerprint
//   - 400: payload rejected (bad JSON, missing fields, unknown status)
//   - 503: ingest unavailable (queue saturation or persistence failure); redelivery required
//   - 500: internal failure not classified above
type IngestResult struct {
	Status           int
	Message          string
	Persisted        bool           // The accepted delivery was persisted synchronously.
	AlreadyProcessed bool           // Matching terminal duplicate, not an ignored event.
	QueueFull        bool           // Admission capacity exceeded.
	ciAttempt        *ciHTTPAttempt // only exact newly admitted authenticated HTTP attempt
}

// Ingest performs the transport-agnostic part of accepting a webhook
// delivery: payload decoding, validation, extraction of ordering metadata
// and durable admission to the ordering service. Signature verification is the
// caller's responsibility (HTTP middleware verifies HMAC; the WebSocket
// relay is authenticated by token at connection time and does not need
// per-frame verification).
func (h *WebhookHandler) Ingest(ctx context.Context, eventType, deliveryID string, body []byte) IngestResult {
	// Direct/relay callers keep ordinary ingest but do not have the private
	// notification provenance established by the authenticated HTTP handler.
	return h.ingest(ctx, eventType, deliveryID, body, false)
}

func (h *WebhookHandler) ingest(ctx context.Context, eventType, deliveryID string, body []byte, verifiedHTTP bool) IngestResult {
	return h.ingestWithReceipt(ctx, eventType, deliveryID, body, verifiedHTTP, nil, false)
}

func (h *WebhookHandler) ingestWithReceipt(ctx context.Context, eventType, deliveryID string, body []byte, verifiedHTTP bool, attempt *ciHTTPAttempt, ambiguousNativeHeaders bool) IngestResult {
	var ciGeneration ciIngressGeneration
	if verifiedHTTP && h.ciCompletion != nil && eventType == "workflow_run" {
		ciGeneration = h.ciCompletion.ingressGeneration()
		ciGeneration.ambiguousNativeHeaders = ambiguousNativeHeaders
	}

	if eventType == "" {
		return IngestResult{Status: http.StatusBadRequest, Message: "Missing event type"}
	}
	if deliveryID == "" || len(deliveryID) > 200 {
		return IngestResult{Status: http.StatusBadRequest, Message: "Invalid delivery ID"}
	}
	if len(body) > 10*1024*1024 {
		return IngestResult{Status: http.StatusRequestEntityTooLarge, Message: "Request body too large"}
	}

	finish, err := h.orderingService.BeginAdmission()
	if err != nil {
		queueFull := errors.Is(err, services.ErrIngestQueueFull)
		reason := "admission_closed"
		if queueFull {
			reason = "reservation_limit"
		}
		metrics.GetRegistry().WebhookAdmissionFailuresTotal.WithLabelValues(reason).Inc()
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "rejected_admission").Inc()
		return IngestResult{Status: http.StatusServiceUnavailable, Message: "Webhook admission unavailable; redelivery required", QueueFull: queueFull}
	}
	defer finish()

	// GitHub may send either application/json or application/x-www-form-urlencoded;
	// only the form variant needs payload= unwrapping.
	jsonData := body
	if bodyStr := string(body); strings.HasPrefix(bodyStr, "payload=") {
		decodedBody, err := url.QueryUnescape(bodyStr)
		if err != nil {
			logger.Logger.Error("Failed to decode URL-encoded payload", zap.Error(err))
			return IngestResult{Status: http.StatusBadRequest, Message: "Failed to decode URL-encoded payload"}
		}
		const prefix = "payload="
		if !strings.HasPrefix(decodedBody, prefix) {
			logger.Logger.Error("URL-encoded payload does not start with expected prefix",
				zap.String("expected_prefix", prefix))
			return IngestResult{Status: http.StatusBadRequest, Message: "Invalid URL-encoded payload format"}
		}
		jsonData = []byte(decodedBody[len(prefix):])
	}

	// These event types are reserved for synchronous, metadata-only ingest.
	// Do not enqueue their raw comment/review bodies for spill or replay.
	if eventType == "issue_comment" || eventType == "pull_request_review" {
		return h.ingestReviewActivity(ctx, eventType, deliveryID, jsonData)
	}

	var payload map[string]interface{}
	if err := json.Unmarshal(jsonData, &payload); err != nil {
		logger.Logger.Error("Failed to parse JSON payload",
			zap.Error(err))
		return IngestResult{Status: http.StatusBadRequest, Message: "Invalid JSON payload"}
	}

	handler, exists := h.handlers[eventType]
	if !exists {
		logger.Logger.Warn("No handler registered for event type", zap.String("event_type", eventType))
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "ignored").Inc()
		return IngestResult{Status: http.StatusOK, Message: "Event type not supported"}
	}

	extractedTime, err := handler.ExtractEventTimestamp(jsonData)
	if errors.Is(err, errIgnoredCheckAction) {
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "ignored").Inc()
		return IngestResult{Status: http.StatusOK, Message: "Event action not supported"}
	}
	if err != nil {
		logger.Logger.Error("Failed to extract event timestamp",
			zap.Error(err),
			zap.String("event_type", eventType),
			zap.String("delivery_id", deliveryID))
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "rejected_invalid").Inc()
		return IngestResult{Status: http.StatusBadRequest, Message: "Failed to extract event timestamp"}
	}

	orderingKey, err := handler.ExtractOrderingKey(jsonData)
	if err != nil {
		logger.Logger.Error("Failed to extract ordering key",
			zap.Error(err),
			zap.String("event_type", eventType),
			zap.String("delivery_id", deliveryID))
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "rejected_invalid").Inc()
		return IngestResult{Status: http.StatusBadRequest, Message: "Failed to extract ordering key"}
	}

	statusPriority, err := handler.GetStatusPriority(jsonData)
	if err != nil {
		logger.Logger.Error("Failed to extract status priority",
			zap.Error(err),
			zap.String("event_type", eventType),
			zap.String("delivery_id", deliveryID))
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "rejected_invalid").Inc()
		return IngestResult{Status: http.StatusBadRequest, Message: "Failed to extract status priority"}
	}

	orderedEvent := &models.OrderedEvent{
		Sequence: models.EventSequence{
			EventID:    deliveryID,
			Timestamp:  extractedTime,
			DeliveryID: deliveryID,
			ReceivedAt: time.Now(),
		},
		EventType:      eventType,
		RawPayload:     jsonData,
		OrderingKey:    orderingKey,
		StatusPriority: statusPriority,
	}

	var observer func(database.AdmissionOutcome, error)
	var prepared *ciAdmission
	if verifiedHTTP && h.ciCompletion != nil && ctx.Err() == nil {
		if pending := h.ciCompletion.prepare(orderedEvent, ciGeneration, attempt); pending != nil {
			prepared = pending
			observer = func(outcome database.AdmissionOutcome, err error) { h.ciCompletion.finish(pending, outcome, err) }
		}
	}
	// The optional projection must not consume the existing database
	// transaction's five-second budget.
	admissionCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	outcome, err := h.orderingService.AdmitEventWithObserver(admissionCtx, orderedEvent, sha256.Sum256(body), observer)
	if err != nil {
		// Do not log database errors or payload bodies at admission.
		reason := database.AdmissionFailureCategory(err)
		logger.Logger.Error("Webhook admission failed", zap.String("event_type", eventType), zap.String("delivery_id", deliveryID), zap.String("reason", reason))
		metrics.GetRegistry().WebhookAdmissionFailuresTotal.WithLabelValues(reason).Inc()
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "rejected_persistence").Inc()
		return IngestResult{Status: http.StatusServiceUnavailable, Message: "Webhook admission failed; redelivery required", QueueFull: errors.Is(err, database.ErrAdmissionCapacity)}
	}
	switch outcome {
	case database.AdmissionNew, database.AdmissionPending:
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "accepted").Inc()
		result := IngestResult{Status: http.StatusAccepted, Message: "Event persisted for processing", Persisted: true}
		if outcome == database.AdmissionNew && prepared != nil && prepared.httpAttempt != nil {
			result.ciAttempt = prepared.httpAttempt
		}
		return result
	case database.AdmissionProcessed:
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "duplicate_processed").Inc()
		return IngestResult{Status: http.StatusOK, Message: "Event already processed", AlreadyProcessed: true}
	case database.AdmissionConflict:
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "rejected_conflict").Inc()
		return IngestResult{Status: http.StatusConflict, Message: "Delivery identity conflict"}
	case database.AdmissionFailed:
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "duplicate_failed").Inc()
		return IngestResult{Status: http.StatusUnprocessableEntity, Message: "Delivery previously failed; operator review required"}
	default:
		metrics.GetRegistry().WebhookAdmissionFailuresTotal.WithLabelValues("inconsistent_state").Inc()
		metrics.GetRegistry().WebhookEventsTotal.WithLabelValues(eventType, "rejected_persistence").Inc()
		return IngestResult{Status: http.StatusServiceUnavailable, Message: "Webhook admission unavailable; redelivery required"}
	}
}

// Handle processes incoming webhook events
func (h *WebhookHandler) Handle() gin.HandlerFunc {
	return func(c *gin.Context) {
		body, err := io.ReadAll(c.Request.Body)
		if err != nil {
			logger.Logger.Error("Failed to read request body", zap.Error(err))
			c.JSON(http.StatusBadRequest, gin.H{"error": "Failed to read request body"})
			return
		}

		eventTypeVal, exists := c.Get("eventType")
		if !exists {
			logger.Logger.Error("Event type not found in context")
			c.JSON(http.StatusBadRequest, gin.H{"error": "Missing event type"})
			return
		}
		eventTypeStr, ok := eventTypeVal.(string)
		if !ok {
			logger.Logger.Error("Event type is not a string")
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid event type"})
			return
		}

		deliveryID := c.GetHeader(GitHubDeliveryHeader)

		verified, _ := c.Request.Context().Value(verifiedHTTPWebhookKey{}).(bool)
		// Keep actual HMAC authentication separate from transport-header
		// ambiguity. Only an eligible native completion observation may report
		// that refusal; ordinary webhook admission is unchanged.
		ambiguousNativeHeaders := verified && h.ciCompletion != nil && h.ciCompletion.options.NativeReceiptOnly &&
			(len(c.Request.Header.Values(GitHubDeliveryHeader)) != 1 ||
				len(c.Request.Header.Values(GitHubEventHeader)) != 1)
		var attempt *ciHTTPAttempt
		if verified && eventTypeStr == "workflow_run" && h.ciCompletion != nil && h.ciCompletion.options.RequireProviderReceipt {
			hooks := c.Request.Header.Values("X-GitHub-Hook-ID")
			if len(hooks) == 1 {
				attempt = newCIHTTPAttempt(hooks[0])
			}
		}
		result := h.ingestWithReceipt(c.Request.Context(), eventTypeStr, deliveryID, body, verified, attempt, ambiguousNativeHeaders)
		switch {
		case result.Status == http.StatusAccepted && result.Persisted:
			if result.ciAttempt != nil {
				c.Header(CIReceiptHeader, result.ciAttempt.nonce)
			}
			c.JSON(result.Status, gin.H{"status": "persisted", "message": result.Message})
			if result.ciAttempt != nil {
				close(result.ciAttempt.responseReady)
			}
		case result.Status == http.StatusOK && result.AlreadyProcessed:
			c.JSON(result.Status, gin.H{"status": "processed", "message": result.Message})
		case result.Status == http.StatusOK:
			c.JSON(result.Status, gin.H{"status": "ignored", "message": result.Message})
		default:
			c.JSON(result.Status, gin.H{"error": result.Message})
		}
	}
}

// A failed cold-path delivery must yield to other pending deliveries.
const persistedEventRetryDelay = 30 * time.Second

var errMissingReplayPayload = fmt.Errorf("persisted webhook payload missing: %w", services.ErrPermanent)

func (h *WebhookHandler) processOrderedEvent(event *models.OrderedEvent) error {
	return h.processOrderedEventContext(context.Background(), event)
}

func (h *WebhookHandler) processOrderedEventContext(ctx context.Context, event *models.OrderedEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	var pendingNotification *ciAdmission
	if h.ciCompletion != nil {
		pendingNotification = h.ciCompletion.claim(event)
	}
	// All admitted deliveries replay from SQLite. The legacy Persisted
	// distinction is retained for focused processing tests and old spills.
	if event.Persisted && len(event.RawPayload) == 0 {
		logger.Logger.Warn("Persisted delivery has no replay payload", zap.String("delivery_id", event.Sequence.DeliveryID))
		h.recordReplayFailure(ctx, event, errMissingReplayPayload)
		if pendingNotification != nil {
			h.ciCompletion.recordTerminal(pendingNotification, ciObsNativeError)
		}
		return errMissingReplayPayload
	}

	handler, exists := h.handlers[event.EventType]

	if !exists {
		logger.Logger.Warn("No handler registered for event type", zap.String("event_type", event.EventType))
		err := fmt.Errorf("event type %s: %w", event.EventType, services.ErrPermanent)
		if event.Persisted {
			h.recordReplayFailure(ctx, event, err)
		}
		if pendingNotification != nil {
			h.ciCompletion.recordTerminal(pendingNotification, ciObsNativeError)
		}
		return err
	}

	jsonData := event.RawPayload

	var err error
	var mutation database.RunMutationResult
	if runHandler, ok := handler.(*WorkflowRunHandler); pendingNotification != nil && ok {
		mutation, err = runHandler.handleEventWithMutation(ctx, jsonData, &event.Sequence, true)
	} else {
		err = handler.HandleEventContext(ctx, jsonData, &event.Sequence)
	}
	if err != nil {
		logger.Logger.Error("Failed to handle event", zap.Error(err),
			zap.String("event_type", event.EventType),
			zap.String("delivery_id", event.Sequence.DeliveryID))
		if event.Persisted {
			h.recordReplayFailure(ctx, event, err)
		}
		if pendingNotification != nil {
			h.ciCompletion.recordTerminal(pendingNotification, ciObsNativeError)
		}
		return fmt.Errorf("failed to handle event: %w", err)
	}

	if event.Persisted {
		receiptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := h.db.MarkEventProcessed(receiptCtx, event.Sequence.DeliveryID); err != nil {
			h.recordReplayFailure(ctx, event, err)
			if pendingNotification != nil {
				h.ciCompletion.recordTerminal(pendingNotification, ciObsReceiptError)
			}
			return err
		}
		if pendingNotification != nil {
			if mutation.Changed && mutation.NativeEffectCommitted && mutation.NewTerminalMutation {
				h.ciCompletion.enqueue(pendingNotification)
			} else {
				h.ciCompletion.recordTerminal(pendingNotification, ciObsNoTerminal)
			}
		}
	}
	return nil
}

// CloseAdmission refuses new HTTP and relay ingestion before HTTP shutdown.
func (h *WebhookHandler) CloseAdmission() {
	h.SetCICompletionRecoveryMode(true)
	if h.orderingService != nil {
		h.orderingService.CloseAdmission()
	}
}

func (h *WebhookHandler) Shutdown() {
	if h.ciCompletion != nil {
		h.ciCompletion.stop()
	}
	if h.orderingService != nil {
		h.orderingService.Stop()
		logger.Logger.Info("WebhookHandler ordering service stopped")
	}
}

func (h *WebhookHandler) recordReplayFailure(parent context.Context, event *models.OrderedEvent, cause error) {
	if parent.Err() != nil {
		// A shutting-down or expired worker leaves durable pending evidence
		// for normal restart, without a fresh unbounded retry-state write.
		return
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	var err error
	if services.IsPermanent(cause) {
		reason := database.WebhookFailurePermanent
		if errors.Is(cause, errMissingReplayPayload) {
			reason = database.WebhookFailureMissingPayload
		}
		err = h.db.MarkEventFailed(ctx, event.Sequence.DeliveryID, reason)
	} else {
		err = h.db.DeferEventRetry(ctx, event.Sequence.DeliveryID, time.Now().Add(persistedEventRetryDelay))
	}
	if err != nil {
		logger.Logger.Error("Failed to persist webhook retry state", zap.String("delivery_id", event.Sequence.DeliveryID), zap.Error(err))
	}
}
