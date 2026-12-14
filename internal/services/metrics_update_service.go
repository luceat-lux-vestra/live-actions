package services

import (
	"context"
	"sync"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gateixeira/live-actions/pkg/metrics"
	"go.uber.org/zap"
)

// Bound committed-change reads to ten per second in sustained bursts while
// keeping the first read after idle immediate. History cadence is independent.
const minCountRefreshInterval = 100 * time.Millisecond

type MetricsUpdateService struct {
	db       database.DatabaseInterface
	registry *metrics.Registry
	interval time.Duration
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	mutex    sync.RWMutex
	publish  func(models.MetricsUpdateEvent)
	refresh  chan struct{}
	last     models.MetricsUpdateEvent
	hasLast  bool
}

func NewMetricsUpdateService(db database.DatabaseInterface, interval time.Duration, ctx context.Context, publish func(models.MetricsUpdateEvent)) *MetricsUpdateService {
	ctx, cancel := context.WithCancel(ctx)

	return &MetricsUpdateService{
		db:       db,
		registry: metrics.GetRegistry(),
		interval: interval,
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
		publish:  publish,
		refresh:  make(chan struct{}, 1),
	}
}

func (s *MetricsUpdateService) Start() {
	defer close(s.done)

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	cooldown := time.NewTimer(minCountRefreshInterval)
	cooldown.Stop()
	defer cooldown.Stop()
	refresh := (<-chan struct{})(s.refresh)

	// Update immediately on start
	s.updateMetrics()

	for {
		select {
		case <-s.ctx.Done():
			logger.Logger.Info("Metrics update service stopped")
			return
		case <-ticker.C:
			s.updateMetrics()
		case <-refresh:
			s.refreshCounts()
			// Leave subsequent signals in the single-slot mailbox until the
			// cooldown expires. Its trailing read observes the final state.
			refresh = nil
			cooldown.Reset(minCountRefreshInterval)
		case <-cooldown.C:
			refresh = s.refresh
		}
	}
}

func (s *MetricsUpdateService) Stop() {
	s.cancel()
	<-s.done // Wait for completion
}

// RequestCountRefresh signals a committed run/job change without waiting on
// the database. A one-slot mailbox coalesces bursts; a commit during a read
// can enqueue one trailing refresh. The existing service owns all reads.
func (s *MetricsUpdateService) RequestCountRefresh() {
	if s.ctx.Err() != nil {
		return
	}
	select {
	case s.refresh <- struct{}{}:
	default:
	}
}

func (s *MetricsUpdateService) refreshCounts() {
	counts, err := s.db.ObserveJobCounts(s.ctx)
	if err != nil {
		logger.Logger.Error("Failed to refresh current counts", zap.Error(err))
		// Retry publication on the next successful periodic observation,
		// including a subscriber's initial snapshot if this read failed.
		s.hasLast = false
		return
	}
	// Always publish the committed-change observation: a REST client may
	// have seen an intermediate count even if the net change is zero.
	s.publishCounts(counts, true)
}

func (s *MetricsUpdateService) publishCounts(counts models.MetricsUpdateEvent, committedChange bool) {
	previous, hadLast := s.last, s.hasLast
	s.last, s.hasLast = counts, true
	if s.publish == nil {
		return
	}
	// ObserveJobCounts allocates one revision per successful observation on
	// the shared DB wrapper. A gap means REST (or another observer) may
	// have seen an intermediate value, even if the worker sees no change.
	// Publish a corrective revision in that case, including after reconnect.
	if committedChange || !hadLast || previous.Epoch != counts.Epoch ||
		counts.Revision > previous.Revision+1 ||
		previous.RunningJobs != counts.RunningJobs || previous.QueuedJobs != counts.QueuedJobs ||
		previous.RunningRuns != counts.RunningRuns || previous.QueuedRuns != counts.QueuedRuns {
		s.publish(counts)
	}
}

func (s *MetricsUpdateService) updateMetrics() {
	// Lock to prevent concurrent updates
	s.mutex.Lock()
	defer s.mutex.Unlock()

	counts, err := s.db.ObserveJobCounts(s.ctx)
	if err != nil {
		logger.Logger.Error("Failed to get current job counts", zap.Error(err))
		return
	}

	running, queued := counts.RunningJobs, counts.QueuedJobs
	s.registry.UpdateCurrentJobCounts(running, queued)

	// Retain periodic history/gauges and detect changes from cleanup or
	// reconciliation paths. Suppress unchanged consecutive observations;
	// a revision gap still requires a corrective publication.
	s.publishCounts(counts, false)

	// Update per-label gauges
	labelCounts, err := s.db.GetCurrentJobCountsByLabel(s.ctx)
	if err != nil {
		logger.Logger.Error("Failed to get job counts by label", zap.Error(err))
	} else {
		s.registry.ResetJobsByLabel()
		for _, lc := range labelCounts {
			s.registry.UpdateJobsByLabel(lc.Label, lc.Running, lc.Queued)
		}
	}

	// Store a snapshot for historical charts
	if err := s.db.InsertMetricsSnapshot(s.ctx, running, queued); err != nil {
		logger.Logger.Error("Failed to insert metrics snapshot", zap.Error(err))
	}
}
