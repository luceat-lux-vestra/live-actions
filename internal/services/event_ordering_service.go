package services

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gateixeira/live-actions/pkg/metrics"
	"go.uber.org/zap"
)

// ErrIngestQueueFull indicates bounded in-flight admission saturation.
var ErrIngestQueueFull = errors.New("webhook admission capacity reached")
var ErrAdmissionClosed = errors.New("webhook admission closed")

// ErrPermanent wraps errors that are known to be unrecoverable: bad payload,
// schema mismatch, unknown event type. Events that fail with this sentinel
// MUST NOT be retried — the failure would just repeat on every replay.
//
// ErrTransient wraps errors that are expected to succeed on retry: SQLite
// busy/locked, transient I/O. Events that fail with this sentinel are
// kept in webhook_events so the replay worker retries them.
//
// Any error that is neither classified is treated as transient (defer +
// retry) — that's the safe default; an event silently dropped is much worse
// than one extra cold-path retry.
var (
	ErrPermanent = errors.New("permanent processing error")
	ErrTransient = errors.New("transient processing error")
)

// IsPermanent reports whether err should NOT be retried.
func IsPermanent(err error) bool {
	return errors.Is(err, ErrPermanent)
}

// The in-memory queue no longer owns admitted work. These reservations
// bound concurrent admission transactions (including review metadata).
// Pending events are held only in SQLite until a successful replay.
const defaultAdmissionCapacity = 64

type EventOrderingService struct {
	db          database.DatabaseInterface
	processFunc func(context.Context, *models.OrderedEvent) error

	flushInterval time.Duration
	maxAge        time.Duration
	batchSize     int
	wake          chan struct{}

	admissionMu       sync.Mutex
	admissionClosed   bool
	admissionActive   int
	admissionCapacity int
	admissions        sync.WaitGroup

	mutex  sync.Mutex
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

func NewEventOrderingService(db database.DatabaseInterface, processFunc func(context.Context, *models.OrderedEvent) error) *EventOrderingService {
	ctx, cancel := context.WithCancel(context.Background())
	return &EventOrderingService{
		db: db, processFunc: processFunc,
		// Immediate admission wakeups preserve low latency; the ticker
		// catches pending rows after restart and expired retry eligibility.
		flushInterval: time.Second, maxAge: 0, batchSize: 500,
		wake: make(chan struct{}, 1), admissionCapacity: defaultAdmissionCapacity,
		ctx: ctx, cancel: cancel,
	}
}

func (s *EventOrderingService) Start() {
	s.wg.Add(1)
	go s.flushWorker()
}

// BeginAdmission reserves admission under the same lock used to close it.
// All accepted ingress must own a reservation through committing or failing.
func (s *EventOrderingService) BeginAdmission() (func(), error) {
	s.admissionMu.Lock()
	defer s.admissionMu.Unlock()
	if s.admissionClosed || s.ctx.Err() != nil {
		return nil, ErrAdmissionClosed
	}
	if s.admissionActive >= s.admissionCapacity {
		return nil, ErrIngestQueueFull
	}
	s.admissionActive++
	s.admissions.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			s.admissionMu.Lock()
			s.admissionActive--
			s.admissionMu.Unlock()
			s.admissions.Done()
		})
	}, nil
}

func (s *EventOrderingService) CloseAdmission() {
	s.admissionMu.Lock()
	s.admissionClosed = true
	s.admissionMu.Unlock()
}

// AdmissionClosed can be inspected independently of queue depth.
func (s *EventOrderingService) AdmissionClosed() bool {
	s.admissionMu.Lock()
	defer s.admissionMu.Unlock()
	return s.admissionClosed
}

// IngestQueueLen and IngestQueueCap retain the monitoring API names. They
// now describe in-flight admission reservations, not buffered event payloads.
func (s *EventOrderingService) IngestQueueLen() int {
	s.admissionMu.Lock()
	defer s.admissionMu.Unlock()
	return s.admissionActive
}
func (s *EventOrderingService) IngestQueueCap() int { return s.admissionCapacity }

// WebhookAdmissionUsage reads the durable backlog independently of in-flight
// reservations. The database maintains a single-row transactional projection.
func (s *EventOrderingService) WebhookAdmissionUsage(ctx context.Context) (database.WebhookAdmissionUsage, error) {
	return s.db.WebhookAdmissionUsage(ctx)
}

// Stop closes admission and waits for every reservation before stopping
// processing. Accepted payloads remain durable even if the worker cannot
// finish all replay work during the bounded shutdown flush.
func (s *EventOrderingService) Stop() {
	s.CloseAdmission()
	s.admissions.Wait()
	s.cancel()
	s.wg.Wait()
}

// AdmitEvent is called only while the caller owns the admission reservation.
// The wake channel contains no payload; dropping a wake signal is harmless.
func (s *EventOrderingService) AdmitEvent(ctx context.Context, event *models.OrderedEvent, fingerprint [sha256.Size]byte) (database.AdmissionOutcome, error) {
	return s.AdmitEventWithObserver(ctx, event, fingerprint, nil)
}

// AdmitEventWithObserver informs an optional in-process, nonblocking
// observer of this exact admission result before the immediate worker wake.
// The periodic worker can already see a committed row; an observer must
// safely drop eligibility if that first attempt won the race.
func (s *EventOrderingService) AdmitEventWithObserver(ctx context.Context, event *models.OrderedEvent, fingerprint [sha256.Size]byte, observer func(database.AdmissionOutcome, error)) (database.AdmissionOutcome, error) {
	outcome, err := s.db.AdmitWebhookEvent(ctx, event, fingerprint)
	if observer != nil {
		observer(outcome, err)
	}
	if err == nil && (outcome == database.AdmissionNew || outcome == database.AdmissionPending) {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
	return outcome, err
}

func (s *EventOrderingService) flushWorker() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			// Stop first drains reservations. A final bounded replay is
			// optional; remaining pending rows are safe for restart.
			s.flushAll()
			return
		case <-ticker.C:
			s.flushReadyEvents()
		case <-s.wake:
			s.flushReadyEvents()
		}
	}
}

// drainBudget bounds how long flushReadyEvents will keep pulling batches
// before yielding back to the ticker. This caps mutex/writer monopolisation
// so the ingest worker keeps its share of the single-writer SQLite pool.
const drainBudget = 500 * time.Millisecond

// maxDrainIterations is a hard ceiling on how many batches a single tick
// will pull, guarding against pathological loops if a query keeps returning
// the configured batchSize.
const maxDrainIterations = 20

func (s *EventOrderingService) flushReadyEvents() {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	start := time.Now()
	processed := 0
	defer func() {
		reg := metrics.GetRegistry()
		reg.FlushBatchDurationSeconds.Observe(time.Since(start).Seconds())
		if processed > 0 {
			reg.FlushBatchEvents.Observe(float64(processed))
		}
	}()

	deadline := time.Now().Add(drainBudget)
	for i := 0; i < maxDrainIterations; i++ {
		if s.ctx.Err() != nil {
			return
		}
		events, err := s.db.GetPendingEventsByAge(s.ctx, s.maxAge, s.batchSize)
		if err != nil {
			logger.Logger.Error("Failed to fetch pending events", zap.Error(err))
			return
		}
		if len(events) == 0 {
			return
		}
		logger.Logger.Debug("Processing batch of pending events",
			zap.Int("count", len(events)),
			zap.Int("iteration", i))
		processed += s.processEventsWithContext(s.ctx, events)

		// Stop early when the backlog is drained or our time slice is up.
		if len(events) < s.batchSize || time.Now().After(deadline) {
			return
		}
	}
}

func (s *EventOrderingService) flushAll() {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	// Use a fresh context: s.ctx is already cancelled at this point.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for {
		if ctx.Err() != nil {
			logger.Logger.Warn("flushAll deadline reached with events still pending")
			return
		}
		events, err := s.db.GetPendingEventsGrouped(ctx, 1000)
		if err != nil {
			logger.Logger.Error("Failed to fetch all pending events", zap.Error(err))
			return
		}
		if len(events) == 0 {
			return
		}
		logger.Logger.Debug("Processing all pending events",
			zap.Int("count", len(events)))
		s.processEventsWithContext(ctx, events)
		if len(events) < 1000 {
			return
		}
	}
}

func (s *EventOrderingService) processEventsWithContext(ctx context.Context, events []*models.OrderedEvent) int {
	attempted := 0

	blocked := make(map[string]bool)
	for _, event := range events {
		if ctx.Err() != nil {
			return attempted
		}
		orderedWorkflow := event.Persisted && (event.EventType == "workflow_job" || event.EventType == "workflow_run")
		key := event.EventType + ":" + event.OrderingKey
		if orderedWorkflow && blocked[key] {
			continue
		}
		attempted++
		if err := s.processFunc(ctx, event); err != nil {
			if orderedWorkflow && !IsPermanent(err) {
				blocked[key] = true
			}
			logger.Logger.Error("Failed to process event",
				zap.String("event_type", event.EventType),
				zap.String("delivery_id", event.Sequence.DeliveryID),
				zap.String("ordering_key", event.OrderingKey),
				zap.Int("status_priority", event.StatusPriority),
				zap.Error(err))
			continue
		}

		logger.Logger.Debug("Event processed successfully",
			zap.String("event_type", event.EventType),
			zap.String("delivery_id", event.Sequence.DeliveryID),
			zap.String("ordering_key", event.OrderingKey),
			zap.Int("status_priority", event.StatusPriority))
	}
	return attempted
}
