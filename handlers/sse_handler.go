package handlers

import (
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gateixeira/live-actions/pkg/metrics"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// SSEEvent represents a server-sent event
type SSEEvent struct {
	Type string      `json:"type"`
	Data interface{} `json:"data"`
}

// defaultCoalesceInterval bounds how often we emit a given event type to
// connected SSE clients. Under high webhook throughput this collapses bursts
// (one per processed event) into at most ~2 emits/sec/type, keeping only the
// most recent payload. The UI re-fetches detail data via the REST API on each
// update, so dropping intermediate states is safe.
const defaultCoalesceInterval = 500 * time.Millisecond

const (
	sseHeartbeatInterval = 30 * time.Second
	sseFrameWriteTimeout = 30 * time.Second
)

// SSEHandler handles server-sent events. It maintains a registry of connected
// clients and fans every emitted event out to all of them.
type SSEHandler struct {
	coalescer *sseCoalescer

	mu   sync.Mutex
	subs map[*sseSubscriber]struct{}
}

// sseSubscriber represents a single connected SSE client. Each connected
// browser gets its own buffered channel so a slow client cannot starve other
// clients of events.
type sseSubscriber struct {
	ch     chan SSEEvent
	counts chan SSEEvent // replaceable latest absolute count, separate from invalidations
}

// subscriberBufferSize bounds how many pending events we will queue per
// connected client before dropping. With the coalescer in front emitting at
// most ~2/sec/type, this is large enough to absorb GC pauses or brief
// network slowness without dropping under normal load.
const subscriberBufferSize = 100

// sseCoalescer keeps only the latest payload per event type and emits at most
// once per interval via a single ticker goroutine.
type sseCoalescer struct {
	mu       sync.Mutex
	pending  map[string]SSEEvent
	interval time.Duration
	sender   func(SSEEvent)
	stopCh   chan struct{}
	doneCh   chan struct{}
	stopOnce sync.Once
}

func newSSECoalescer(interval time.Duration, sender func(SSEEvent)) *sseCoalescer {
	c := &sseCoalescer{
		pending:  make(map[string]SSEEvent),
		interval: interval,
		sender:   sender,
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	go c.run()
	return c
}

func (c *sseCoalescer) run() {
	defer close(c.doneCh)
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stopCh:
			c.flush()
			return
		case <-ticker.C:
			c.flush()
		}
	}
}

func (c *sseCoalescer) submit(ev SSEEvent) {
	c.mu.Lock()
	c.pending[ev.Type] = ev
	c.mu.Unlock()
}

func (c *sseCoalescer) flush() {
	c.mu.Lock()
	if len(c.pending) == 0 {
		c.mu.Unlock()
		return
	}
	events := make([]SSEEvent, 0, len(c.pending))
	for _, e := range c.pending {
		events = append(events, e)
	}
	c.pending = make(map[string]SSEEvent)
	c.mu.Unlock()
	for _, e := range events {
		c.sender(e)
	}
}

func (c *sseCoalescer) stop() {
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
	<-c.doneCh
}

// Global SSE handler instance
var (
	sseHandler *SSEHandler
	sseOnce    sync.Once
)

func InitSSEHandler() {
	sseOnce.Do(func() {
		h := &SSEHandler{
			subs: make(map[*sseSubscriber]struct{}),
		}
		h.coalescer = newSSECoalescer(defaultCoalesceInterval, h.sendEventNow)
		sseHandler = h
	})
}

func GetSSEHandler() *SSEHandler {
	InitSSEHandler()
	return sseHandler
}

// SendEvent emits an event immediately. Use SendEventCoalesced for high-volume
// invalidation event types where intermediate states are not needed (e.g.
// workflow_update under load).
func (h *SSEHandler) SendEvent(eventType string, data interface{}) {
	if h == nil {
		return
	}
	h.sendEventNow(SSEEvent{Type: eventType, Data: data})
}

// SendEventCoalesced records the latest payload for the given event type; the
// coalescer ticker emits the most recent one at most once per interval.
func (h *SSEHandler) SendEventCoalesced(eventType string, data interface{}) {
	if h == nil || h.coalescer == nil {
		return
	}
	h.coalescer.submit(SSEEvent{Type: eventType, Data: data})
}

func (h *SSEHandler) sendEventNow(event SSEEvent) {
	if h == nil {
		return
	}
	// Snapshot subscribers under the lock so a slow consumer cannot block
	// fanout to its peers (the actual send happens outside the lock).
	h.mu.Lock()
	subs := make([]*sseSubscriber, 0, len(h.subs))
	for s := range h.subs {
		subs = append(subs, s)
	}
	h.mu.Unlock()

	reg := metrics.GetRegistry()
	reg.SSEEventsBroadcastTotal.WithLabelValues(event.Type).Inc()

	for _, s := range subs {
		select {
		case s.ch <- event:
		default:
			// Per-client buffer full: drop this event for that client.
			// They will catch up on the next REST poll.
			reg.SSEEventsDroppedTotal.WithLabelValues(event.Type).Inc()
			logger.Logger.Debug("SSE subscriber buffer full, dropping event",
				zap.String("type", event.Type))
		}
	}
}

// subscribe registers a new connected client and returns its subscription.
// Callers must invoke unsubscribe when the connection ends so the entry is
// removed from the registry.
func (h *SSEHandler) subscribe() *sseSubscriber {
	s := &sseSubscriber{
		ch:     make(chan SSEEvent, subscriberBufferSize),
		counts: make(chan SSEEvent, 1),
	}
	h.mu.Lock()
	if h.subs == nil {
		h.subs = make(map[*sseSubscriber]struct{})
	}
	h.subs[s] = struct{}{}
	h.mu.Unlock()
	return s
}

func (h *SSEHandler) unsubscribe(s *sseSubscriber) {
	h.mu.Lock()
	delete(h.subs, s)
	h.mu.Unlock()
	// We deliberately do NOT close s.ch here. sendEventNow may have captured a
	// reference to this subscriber in its snapshot before we removed it; if we
	// closed the channel, the concurrent send would panic. The channel is
	// orphaned and will be garbage-collected once sendEventNow's snapshot is
	// released.
}

// SubscriberCount reports how many clients are currently connected. Intended
// for tests and observability (exposed as a Prometheus GaugeFunc at startup).
func (h *SSEHandler) SubscriberCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}

// subscriberCount is retained as a lower-case alias for older test call sites.
func (h *SSEHandler) subscriberCount() int { return h.SubscriberCount() }

func (h *SSEHandler) HandleSSE(onSubscribe ...func()) gin.HandlerFunc {
	return h.handleSSE(sseHeartbeatInterval, sseFrameWriteTimeout, onSubscribe...)
}

// HandleSSEUntil ends dashboard streams when the server starts draining.
// It does not cancel the HTTP request context or close subscriber buffers;
// ordinary in-flight requests and the publisher retain their own lifecycles.
func (h *SSEHandler) HandleSSEUntil(shutdownStarted <-chan struct{}, onSubscribe ...func()) gin.HandlerFunc {
	return h.handleSSEUntil(shutdownStarted, sseHeartbeatInterval, sseFrameWriteTimeout, onSubscribe...)
}

func (h *SSEHandler) handleSSE(heartbeatInterval, frameWriteTimeout time.Duration, onSubscribe ...func()) gin.HandlerFunc {
	return h.handleSSEUntil(nil, heartbeatInterval, frameWriteTimeout, onSubscribe...)
}

func (h *SSEHandler) handleSSEUntil(shutdownStarted <-chan struct{}, heartbeatInterval, frameWriteTimeout time.Duration, onSubscribe ...func()) gin.HandlerFunc {
	draining := func() bool {
		select {
		case <-shutdownStarted:
			return true
		default:
			return false
		}
	}
	return func(c *gin.Context) {
		if draining() {
			c.Status(http.StatusServiceUnavailable)
			return
		}
		sub := h.subscribe()
		defer h.unsubscribe(sub)
		// A request racing with the start of shutdown must not register a
		// lasting stream. A stream already writing a frame retains its
		// existing bounded write deadline.
		if draining() {
			c.Status(http.StatusServiceUnavailable)
			return
		}

		c.Header("Content-Type", "text/event-stream")
		c.Header("Cache-Control", "no-cache")
		c.Header("Connection", "keep-alive")

		// Use the underlying writer for Flush: Gin's Flush discards write
		// errors. Keep Gin's renderer so the event wire format is unchanged.
		var writer http.ResponseWriter = c.Writer
		if wrapped, ok := writer.(interface{ Unwrap() http.ResponseWriter }); ok {
			writer = wrapped.Unwrap()
		}
		controller := http.NewResponseController(writer)
		setDeadline := func(deadline time.Time) bool {
			if err := controller.SetWriteDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
				logger.Logger.Debug("Failed to set SSE write deadline", zap.Error(err))
				return false
			}
			return true
		}
		writeFrame := func(name string, data interface{}) bool {
			if draining() {
				return false
			}
			if !setDeadline(time.Now().Add(frameWriteTimeout)) {
				return false
			}
			c.SSEvent(name, data)
			if c.IsAborted() {
				return false
			}
			if err := controller.Flush(); err != nil {
				logger.Logger.Debug("SSE flush failed", zap.Error(err))
				return false
			}
			// Clear the deadline while idle: it bounds this frame, not
			// the lifetime of the stream.
			return setDeadline(time.Time{})
		}

		if !writeFrame("message", map[string]interface{}{
			"type": "connected",
			"data": map[string]string{
				"message":   "SSE connection established",
				"timestamp": time.Now().Format(time.RFC3339),
			},
		}) {
			// Shutdown may start after the subscription checks but before
			// the first frame. If nothing was committed, reject rather than
			// completing an empty successful SSE response. Never relabel a
			// response whose initial frame has already begun to write.
			if draining() && !c.Writer.Written() {
				c.Header("Content-Type", "")
				c.Header("Connection", "")
				c.Status(http.StatusServiceUnavailable)
			}
			return
		}
		// A new stream needs a fresh count even when no workflow changes.
		if !draining() && len(onSubscribe) > 0 && onSubscribe[0] != nil {
			onSubscribe[0]()
		}

		writeEvent := func(event SSEEvent) bool {
			jsonData, err := json.Marshal(event)
			if err != nil {
				logger.Logger.Error("Failed to marshal SSE event", zap.Error(err))
				return true
			}
			return writeFrame("message", string(jsonData))
		}

		keepalive := time.NewTicker(heartbeatInterval)
		defer keepalive.Stop()

		for {
			if draining() {
				return
			}
			select {
			case <-shutdownStarted:
				return
			case event := <-sub.ch:
				if !writeEvent(event) {
					return
				}
			case event := <-sub.counts:
				if !writeEvent(event) {
					return
				}

			case <-c.Request.Context().Done():
				logger.Logger.Debug("SSE client disconnected")
				return

			case <-keepalive.C:
				if !writeFrame("ping", map[string]string{
					"timestamp": time.Now().Format(time.RFC3339),
				}) {
					return
				}
			}
		}
	}
}

// sendCountSnapshot replaces the pending absolute count for each subscriber.
// Only this method writes the count slot; the stream writer only receives.
// The registry lock serializes replacements without waiting for slow clients.
func (h *SSEHandler) sendCountSnapshot(update models.MetricsUpdateEvent) {
	event := SSEEvent{Type: "metrics_update", Data: update}
	metrics.GetRegistry().SSEEventsBroadcastTotal.WithLabelValues(event.Type).Inc()
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.subs {
		select {
		case <-sub.counts:
		default:
		}
		sub.counts <- event
	}
}

// SendMetricsUpdate publishes an ordered absolute count snapshot immediately.
// The metrics worker is the single publisher; clients reject older revisions.
func SendMetricsUpdate(update models.MetricsUpdateEvent) {
	if sseHandler != nil {
		sseHandler.sendCountSnapshot(update)
	}
}

// SendWorkflowUpdate sends a workflow update event. Coalesced because under
// load this is fired once per processed run event; the UI re-fetches the
// table on receipt, so intermediate states can be dropped safely.
func SendWorkflowUpdate(update models.WorkflowUpdateEvent) {
	if sseHandler != nil {
		sseHandler.SendEventCoalesced("workflow_update", update)
	}
}

// SendExternalChecksUpdate invalidates the external-check view. Coalescing
// is safe because clients re-fetch the page rather than replaying row deltas.
func SendExternalChecksUpdate() {
	if sseHandler != nil {
		sseHandler.SendEventCoalesced("external_checks_update", struct{}{})
	}
}

// Independent evidence streams coalesce by event type, not by provider.
func SendCommitStatusesUpdate() {
	if sseHandler != nil {
		sseHandler.SendEventCoalesced("commit_statuses_update", struct{}{})
	}
}

func SendReviewActivityUpdate() {
	if sseHandler != nil {
		sseHandler.SendEventCoalesced("review_activity_update", struct{}{})
	}
}
