package handlers

import (
	"context"
	"errors"
	"time"

	"github.com/gateixeira/live-actions/internal/config"
	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/internal/services"
	"github.com/gateixeira/live-actions/models"
)

type EventHandler interface {
	HandleEvent(eventData []byte, sequence *models.EventSequence) error
	HandleEventContext(ctx context.Context, eventData []byte, sequence *models.EventSequence) error
	GetEventType() string
	ExtractEventTimestamp(eventData []byte) (time.Time, error)
	ExtractOrderingKey(eventData []byte) (string, error)
	GetStatusPriority(eventData []byte) (int, error)
}

type WebhookHandler struct {
	db               database.DatabaseInterface
	handlers         map[string]EventHandler
	orderingService  *services.EventOrderingService
	reviewClassifier *models.ReviewClassifier
	ciCompletion     *ciCompletionDispatcher
}

func NewWebhookHandler(config *config.Config, db database.DatabaseInterface, classifier ...*models.ReviewClassifier) *WebhookHandler {
	var selected *models.ReviewClassifier
	if len(classifier) > 0 {
		selected = classifier[0]
	}
	return NewWebhookHandlerWithCountRefresh(config, db, selected, nil)
}

// NewWebhookHandlerWithCountRefresh wires the optional committed-change
// callback before starting replay workers.
func NewWebhookHandlerWithCountRefresh(config *config.Config, db database.DatabaseInterface, classifier *models.ReviewClassifier, refreshCounts func()) *WebhookHandler {
	wh := newWebhookHandler(config, db, classifier, refreshCounts)
	// Replay workers must not observe an incomplete handler registry.
	wh.orderingService.Start()
	return wh
}

// NewWebhookHandlerWithCICompletion constructs an explicitly opted-in,
// trusted in-process source adapter before replay workers start. The normal
// server uses the default-off constructor unless explicit private configuration
// supplies a qualified attest (no-send) or enabled sender adapter.
func NewWebhookHandlerWithCICompletion(config *config.Config, db database.DatabaseInterface, classifier *models.ReviewClassifier, refreshCounts func(), options CICompletionOptions) (*WebhookHandler, error) {
	// The fixed receiver contract and canonical run links are github.com
	// only. Do not project an Enterprise-host event into that identity.
	if config == nil || config.Vars.GitHubHost != "github.com" {
		return nil, errors.New("CI completion source requires github.com")
	}

	dispatcher, err := newCICompletionDispatcher(options, time.Now)
	if err != nil {
		return nil, err
	}
	wh := newWebhookHandler(config, db, classifier, refreshCounts)
	wh.ciCompletion = dispatcher
	wh.orderingService.Start()
	return wh, nil
}

// SetCICompletionRecoveryMode pauses and invalidates queued/prepared optional
// notifications during separately controlled recovery. It does not change
// webhook admission, receipts, domain writes, or the existing SSE behavior.
func (h *WebhookHandler) SetCICompletionRecoveryMode(paused bool) {
	if h.ciCompletion != nil {
		h.ciCompletion.setRecoveryMode(paused)
	}
}

func newWebhookHandler(config *config.Config, db database.DatabaseInterface, classifier *models.ReviewClassifier, refreshCounts func()) *WebhookHandler {
	wh := &WebhookHandler{
		db:       db,
		handlers: make(map[string]EventHandler),
	}

	wh.reviewClassifier = classifier

	wh.orderingService = services.NewEventOrderingService(db, wh.processOrderedEventContext)

	jobHandler := NewWorkflowJobHandler(config, db)
	jobHandler.refreshCounts = refreshCounts
	runHandler := NewWorkflowRunHandler(db)
	runHandler.refreshCounts = refreshCounts
	wh.RegisterHandler(jobHandler)
	wh.RegisterHandler(runHandler)
	wh.RegisterHandler(NewCheckRunHandler(db))
	wh.RegisterHandler(NewCommitStatusHandler(db))

	return wh
}

func (h *WebhookHandler) RegisterHandler(handler EventHandler) {
	h.handlers[handler.GetEventType()] = handler
}

// OrderingService returns the underlying EventOrderingService so callers
// (e.g. the readiness handler and metrics registration) can inspect queue
// depth/capacity. May be nil before Start() / after Shutdown().
func (h *WebhookHandler) OrderingService() *services.EventOrderingService {
	return h.orderingService
}
