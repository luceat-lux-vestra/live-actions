package services

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gateixeira/live-actions/internal/config"
	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"go.uber.org/zap"
)

const externalCheckRequestBudget = 10
const externalCheckPriorityBudget = 5
const maxExternalFailureCache = 1024

var errExternalCheckBudget = errors.New("external check verification request budget exhausted")

type externalCheckReconciliationStore interface {
	ExternalCheckVerificationUpperID(context.Context) (int64, error)
	ListExternalCheckScheduledCandidates(context.Context, time.Time, time.Time, int64, int64, int, bool, database.ExternalCheckVerificationSchedule) ([]database.ExternalCheckVerificationCandidate, error)
	StoreExternalCheckVerification(context.Context, database.ExternalCheckVerificationCandidate, models.ExternalCheckVerification) (bool, error)
}

type externalCheckReconciler struct {
	store            externalCheckReconciliationStore
	cursor, upperID  int64
	failedUntil      map[int64]time.Time
	refreshView      func()
	preferActive     bool
	priorityDeferred *externalDeferredCheck
	historyDeferred  *externalDeferredCheck
	lastSweepWide    bool
}

// At most one exact immutable revision per lane can await a full-cap
// opportunity. FIFO selection prevents a stream of priority arrivals from
// overtaking previously deferred historical work.
type externalDeferredCheck struct {
	firstID, revision int64
	queuedAt          time.Time
	priority          bool
}

func (e *externalCheckReconciler) isDeferred(revision int64) bool {
	return (e.priorityDeferred != nil && e.priorityDeferred.revision == revision) ||
		(e.historyDeferred != nil && e.historyDeferred.revision == revision)
}

func (e *externalCheckReconciler) deferFullBudget(c database.ExternalCheckVerificationCandidate, priority bool) bool {
	if e.isDeferred(c.Revision) {
		return true
	}
	slot := &e.historyDeferred
	if priority {
		slot = &e.priorityDeferred
	}
	if *slot != nil {
		return false
	}
	*slot = &externalDeferredCheck{firstID: c.State.FirstObservationID, revision: c.Revision, queuedAt: time.Now(), priority: priority}
	return true
}

func (e *externalCheckReconciler) nextWide() *externalDeferredCheck {
	p, h := e.priorityDeferred, e.historyDeferred
	if p != nil && h != nil {
		if h.queuedAt.Before(p.queuedAt) {
			return h
		}
		return p
	}
	if p != nil {
		return p
	}
	// With only historical deferrals, give recent/current checks one normal
	// priority opportunity between full historical turns. A pending lane
	// cannot be overwritten by another partially attempted identity.
	if h != nil && !e.lastSweepWide {
		return h
	}
	return nil
}

func (e *externalCheckReconciler) clearDeferred(d *externalDeferredCheck) {
	if d.priority && e.priorityDeferred == d {
		e.priorityDeferred = nil
	}
	if !d.priority && e.historyDeferred == d {
		e.historyDeferred = nil
	}
}

// EnableExternalCheckVerification must be called before Run, and only by the
// explicit optional configuration path. It shares the native reconciler's
// interval, age cutoff, trusted API origin, client policy and rate-limit state.
func (r *RunReconciler) EnableExternalCheckVerification(store externalCheckReconciliationStore, refreshView ...func()) error {
	if store == nil || r.external != nil || len(refreshView) > 1 {
		return fmt.Errorf("external verification requires one store before Run")
	}
	r.external = &externalCheckReconciler{store: store, failedUntil: make(map[int64]time.Time)}
	if len(refreshView) == 1 {
		r.external.refreshView = refreshView[0]
	}
	return nil
}

// cappedExternalCheckTransport bounds calls to the underlying RoundTripper,
// including dispatches caused by accepted same-origin redirects. It makes no
// retries itself. Transparent retries within the underlying transport (for
// example HTTP/2 refused streams) are not separately counted; the HTTP client
// request timeout still applies.
type cappedExternalCheckTransport struct {
	next      http.RoundTripper
	remaining int
}

func (t *cappedExternalCheckTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.remaining <= 0 {
		return nil, errExternalCheckBudget
	}
	t.remaining--
	return t.next.RoundTrip(req)
}

func (e *externalCheckReconciler) rememberFailure(revision int64, until time.Time) {
	if len(e.failedUntil) >= maxExternalFailureCache {
		var oldestID int64
		var oldest time.Time
		for id, stamp := range e.failedUntil {
			if oldest.IsZero() || stamp.Before(oldest) {
				oldestID, oldest = id, stamp
			}
		}
		delete(e.failedUntil, oldestID)
	}
	e.failedUntil[revision] = until
}

// sweepExternalChecks shares the single native worker and starts only after
// native reconciliation. Verification does not emit workflow events or
// update webhook history, summaries, or native runner metrics.
// saturatedDouble avoids time.Duration overflow for validated native intervals.
func saturatedDouble(d time.Duration) time.Duration {
	if d > time.Duration(1<<63-1)/2 {
		return time.Duration(1<<63 - 1)
	}
	return 2 * d
}

func (r *RunReconciler) sweepExternalChecks(ctx context.Context) {
	e := r.external
	now := time.Now()
	if e == nil || ctx.Err() != nil || now.Before(r.retryAt) {
		return
	}
	upper, err := e.store.ExternalCheckVerificationUpperID(ctx)
	if err != nil {
		logger.Logger.Warn("Failed to capture external verification scan bound", zap.Error(err))
		return
	}
	if upper == 0 {
		e.cursor, e.upperID = 0, 0
		e.priorityDeferred, e.historyDeferred = nil, nil
		e.lastSweepWide = false
		return
	}
	if e.upperID == 0 {
		e.upperID = upper
	}
	policy := database.ExternalCheckVerificationSchedule{
		TerminalBefore: now.Add(-max(r.interval, config.ExternalCheckTerminalRecheck)),
		ObsoleteBefore: now.Add(-max(r.interval, config.ExternalCheckObsoleteRecheck)),
	}
	client := *r.client
	transport := client.Transport
	if transport == nil {
		if base, ok := http.DefaultTransport.(*http.Transport); ok {
			isolated := base.Clone()
			isolated.DisableKeepAlives = true
			defer isolated.CloseIdleConnections()
			transport = isolated
		} else {
			transport = http.DefaultTransport
		}
	}
	shared := &cappedExternalCheckTransport{next: transport, remaining: externalCheckRequestBudget}
	// Any exhausted partial slice, regardless of lane, gets a bounded
	// exact-revision full-cap opportunity. A wide sweep deliberately ends
	// after one identity: residual requests cannot create a chain of wide
	// turns that starves new priority arrivals.
	serveWide := func(d *externalDeferredCheck) bool {
		deferred, err := e.store.ListExternalCheckScheduledCandidates(ctx, now, now.Add(-r.interval), d.firstID-1, d.firstID, 1, r.host == "github.com", policy)
		if err != nil {
			logger.Logger.Warn("Failed to select deferred wide external candidate", zap.Error(err))
			return true
		}
		if len(deferred) != 1 || deferred[0].Revision != d.revision {
			// Invalidate rather than replay after source revision, completion,
			// retention/eligibility expiry or another fresh verification.
			e.clearDeferred(d)
			return false
		}
		e.lastSweepWide = true
		client.Transport = shared
		advance, stop := r.processExternalCheckCandidate(ctx, deferred[0], &client, shared.remaining, d.priority)
		if stop {
			return true
		}
		if advance {
			e.clearDeferred(d)
		}
		return true
	}
	for d := e.nextWide(); d != nil; d = e.nextWide() {
		if serveWide(d) {
			return
		}
	}
	e.lastSweepWide = false
	if e.priorityDeferred == nil {
		// The priority lane sees the current upper bound, independent of the
		// frozen historical cursor. Its nested cap reserves at least five actual
		// dispatches for fair historical progress, including redirects.
		priorityPolicy := policy
		priorityPolicy.PrioritySince = now.Add(-saturatedDouble(r.interval))
		priorityPolicy.PreferActive = e.preferActive
		e.preferActive = !e.preferActive
		priority, err := e.store.ListExternalCheckScheduledCandidates(ctx, now, now.Add(-r.interval), 0, upper, externalCheckRequestBudget, r.host == "github.com", priorityPolicy)
		if err != nil {
			logger.Logger.Warn("Failed to select priority external verification candidates", zap.Error(err))
		}
		priorityBudget := &cappedExternalCheckTransport{next: shared, remaining: externalCheckPriorityBudget}
		client.Transport = priorityBudget
		for _, c := range priority {
			if ctx.Err() != nil || time.Now().Before(r.retryAt) {
				return
			}
			// Start only when the lane has room for the four logical reads.
			// Avoid wasting a tiny tail on a candidate requiring PR scope.
			if e.isDeferred(c.Revision) {
				continue
			}
			if priorityBudget.remaining < 4 {
				break
			}
			_, stop := r.processExternalCheckCandidate(ctx, c, &client, priorityBudget.remaining, true)
			if stop {
				return
			}
		}
	}
	if e.historyDeferred != nil {
		// The alternating ordinary turn gives new/current checks priority.
		// If that opportunity used zero API requests, don't waste an idle
		// interval: the historical slot can safely receive the full cap now.
		if shared.remaining == externalCheckRequestBudget && e.priorityDeferred == nil {
			if serveWide(e.historyDeferred) {
				return
			}
		}
		if e.historyDeferred != nil {
			return
		}
	}
	// Requery after priority writes; same revision already refreshed is no
	// longer eligible. Priority-failed revisions are cooled, not replayed.
	if ctx.Err() != nil || time.Now().Before(r.retryAt) {
		return
	}
	candidates, err := e.store.ListExternalCheckScheduledCandidates(ctx, now, now.Add(-r.interval), e.cursor, e.upperID, externalCheckRequestBudget, r.host == "github.com", policy)
	if err != nil {
		logger.Logger.Warn("Failed to select historical external verification candidates", zap.Error(err))
		return
	}
	client.Transport = shared
	for _, c := range candidates {
		if ctx.Err() != nil || time.Now().Before(r.retryAt) || shared.remaining < 2 {
			return
		}
		if e.isDeferred(c.Revision) {
			// The nested priority slice already attempted this revision;
			// avoid a second partial lookup in this sweep. Other history
			// must still make progress before the next full-budget attempt.
			e.cursor = c.State.FirstObservationID
			continue
		}
		advance, stop := r.processExternalCheckCandidate(ctx, c, &client, shared.remaining, false)
		if advance {
			e.cursor = c.State.FirstObservationID
		}
		if stop || !advance || e.historyDeferred != nil {
			return
		}
	}
	if len(candidates) < externalCheckRequestBudget || e.cursor >= e.upperID {
		e.cursor, e.upperID = 0, 0
	}
}

// Process one bounded immutable observation revision. A whole/priority slice
// exhausted by redirects must not permanently pin the historical cursor;
// defer it as unverified without advancing a small tail that can fit next sweep.
func (r *RunReconciler) processExternalCheckCandidate(ctx context.Context, c database.ExternalCheckVerificationCandidate, client *http.Client, startRemaining int, priority bool) (advance, stop bool) {
	e := r.external
	if until, ok := e.failedUntil[c.Revision]; ok && time.Now().Before(until) {
		return true, false
	}
	delete(e.failedUntil, c.Revision)
	verified, err := r.verifyExternalCheckSnapshot(ctx, c, client, true)
	if ctx.Err() != nil || time.Now().Before(r.retryAt) {
		return false, true
	}
	if errors.Is(err, errExternalCheckBudget) {
		if startRemaining < externalCheckRequestBudget {
			// The identity did not get the entire transport budget. Do not
			// classify or globally cool it; the owning lane has a reserved
			// full-width turn with exact revision revalidation.
			if e.deferFullBudget(c, priority) {
				logger.Logger.Warn("External verification deferred to a full transport slice", zap.Int64("check_run_id", c.State.Observation.Event.CheckRun.ID))
				return true, false
			}
			return false, false
		}
		e.rememberFailure(c.Revision, time.Now().Add(max(r.interval, time.Minute)))
		logger.Logger.Warn("External verification deferred by request budget", zap.Int64("check_run_id", c.State.Observation.Event.CheckRun.ID))
		return true, false
	}
	if err != nil {
		e.rememberFailure(c.Revision, time.Now().Add(time.Hour))
		kind, stage, status := externalCheckFailureKind(err)
		fields := []zap.Field{zap.Int64("repository_id", c.State.Observation.Event.Repository.ID), zap.Int64("check_run_id", c.State.Observation.Event.CheckRun.ID), zap.String("reason", kind), zap.String("stage", stage)}
		if status != 0 {
			fields = append(fields, zap.Int("http_status", status))
		}
		logger.Logger.Warn("External check verification unavailable", fields...)
		return true, false
	}
	if verified.PRScope == "unknown" {
		e.rememberFailure(c.Revision, time.Now().Add(time.Hour))
	}
	wrote, err := e.store.StoreExternalCheckVerification(ctx, c, verified)
	if err != nil {
		logger.Logger.Warn("Failed to store separate external check verification", zap.Int64("check_run_id", verified.CheckRunID), zap.Error(err))
	} else if wrote && e.refreshView != nil {
		e.refreshView()
	}
	return true, false
}
