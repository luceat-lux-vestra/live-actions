package services

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gateixeira/live-actions/internal/config"
	"github.com/gateixeira/live-actions/internal/currentpr"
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
	terminalCursor   int64
	failedUntil      map[int64]time.Time
	refreshView      func()
	preferActive     bool
	priorityDeferred *externalDeferredCheck
	historyDeferred  *externalDeferredCheck
	lastSweepWide    bool
	tinyHistoryNext  bool
	current          *CurrentPRProjection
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
	now := r.externalTime()
	if e == nil || ctx.Err() != nil || now.Before(r.retryAt) {
		return
	}
	upper, err := e.store.ExternalCheckVerificationUpperID(ctx)
	if err != nil {
		logger.Logger.Warn("Failed to capture external verification scan bound", zap.Error(err))
		return
	}
	if upper == 0 {
		e.cursor, e.upperID, e.terminalCursor = 0, 0, 0
		e.priorityDeferred, e.historyDeferred = nil, nil
		e.lastSweepWide = false
		e.tinyHistoryNext = false
		if e.current == nil {
			return
		}
		// No retained identities remain to receive a previously promised
		// wall-protection turn. A quota-only refusal retains that promise.
		e.current.historyWallNext, e.current.historyWallYieldCurrent = false, false
	}
	if e.upperID == 0 {
		e.upperID = upper
	}
	policy := database.ExternalCheckVerificationSchedule{
		TerminalBefore:      now.Add(-max(r.interval, config.ExternalCheckTerminalRecheck)),
		ObsoleteBefore:      now.Add(-max(r.interval, config.ExternalCheckObsoleteRecheck)),
		SkipTerminalRefresh: true,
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
	restBudget := r.externalDispatchAllowance(now)
	fullBudget := restBudget
	currentOnly := restBudget < 2 && e.current != nil
	if fullBudget < 2 {
		if !currentOnly {
			logger.Logger.Info("External check verification sweep deferred", zap.Int("dispatch_budget", fullBudget), zap.String("reason", "quota_reserve"))
			return
		}
		// REST's floor or tiny unusable history allowance does not revoke
		// the independent GraphQL primary budget. A conservative physical
		// slice is still bounded; never dispatch legacy work in this turn.
		fullBudget = externalCheckRequestBudget
	}
	var cancel context.CancelFunc
	if e.current != nil && fullBudget <= externalCheckRequestBudget {
		ctx, cancel = context.WithTimeoutCause(ctx, externalCheckExpandedWall, errExternalCheckSweepDeadline)
	} else {
		ctx, cancel = externalSweepContext(ctx, fullBudget)
	}
	defer cancel()
	cache := newExternalSweepCache()

	wire := newExternalSweepTransport(r, transport, fullBudget)
	wire.effectiveLimit = min(wire.effectiveLimit, restBudget)
	shared := &cappedExternalCheckTransport{next: wire, remaining: fullBudget}
	defer func() {
		logger.Logger.Info("External check verification sweep completed", zap.Int("dispatch_budget", fullBudget), zap.Int("effective_dispatch_budget", wire.effectiveLimit), zap.Int("dispatches", wire.dispatched),
			zap.Int("candidate_attempts", cache.attempts), zap.Int("snapshots_written", cache.stored), zap.Int("repository_cache_hits", cache.repoHits),
			zap.Int("batch_check_hits", cache.batchHits), zap.Int("batch_fallback_errors", cache.batchFallbackErrors), zap.Int("pull_request_cache_hits", cache.prHits),
			zap.Bool("wall_deadline", errors.Is(context.Cause(ctx), errExternalCheckSweepDeadline)), zap.Bool("shared_backoff", r.externalTime().Before(r.retryAt)))
	}()
	state := externalSweepScope{now: now, upper: upper, policy: policy, client: &client, shared: shared, cache: cache, fullBudget: fullBudget, currentOnly: currentOnly}
	r.runExternalSweepLanes(ctx, e, state)
}

type currentTurnOutcome uint8

const (
	historyWholeTurn currentTurnOutcome = iota
	historyResidualTurn
	historyStopped
)

func (r *RunReconciler) runExternalSweepLanes(ctx context.Context, e *externalCheckReconciler, state externalSweepScope) {
	if e.current != nil {
		hadWallPromise := e.current.historyWallNext
		outcome, ranCurrent := r.runCurrentProjectionTurn(ctx, e, state)
		if state.upper > 0 && !state.currentOnly && (hadWallPromise || (ranCurrent && state.fullBudget >= 6)) {
			// Measure actual historical wires, including when current has
			// already expired or the reserved turn itself is interrupted.
			beforeHistory := externalWireDispatches(state.shared)
			defer func() {
				scanComplete := e.upperID == 0 && e.priorityDeferred == nil && e.historyDeferred == nil &&
					ctx.Err() == nil && !r.externalTime().Before(r.retryAt)
				e.current.settleHistoryWallTurn(ctx, state.shared, beforeHistory, ranCurrent, scanComplete)
			}()
		}
		switch outcome {
		case historyStopped:
			return
		case historyResidualTurn:
			// A partial allowance is never a full-width deferred attempt.
			e.lastSweepWide = false
			r.runExternalOrdinaryTurn(ctx, e, state)
			if e.priorityDeferred != nil || e.historyDeferred != nil {
				e.current.historyWideNext = true
			}
			return
		}
	}
	for d := e.nextWide(); d != nil; d = e.nextWide() {
		if r.serveExternalWide(ctx, e, state, d) {
			return
		}
	}
	e.lastSweepWide = false
	if state.fullBudget == 2 {
		r.runExternalTwoRequestTurn(ctx, e, state)
		return
	}
	r.runExternalOrdinaryTurn(ctx, e, state)
}

// runCurrentProjectionTurn explicitly distinguishes whole history, a
// residual history allowance, and a shared/current-only stop. Its second
// result reports whether current actually received this turn's opportunity.
func (r *RunReconciler) runCurrentProjectionTurn(ctx context.Context, e *externalCheckReconciler, s externalSweepScope) (currentTurnOutcome, bool) {
	p := e.current
	deferred := e.priorityDeferred != nil || e.historyDeferred != nil
	tiny := s.fullBudget < 6
	hasHistory := s.upper > 0 && !s.currentOnly
	reserve, run := p.allocateTurn(hasHistory, deferred, tiny)
	if !run {
		return historyWholeTurn, false
	}
	used, err := p.advance(ctx, r.currentGraphQLReader(s.client, s.shared), s.shared.remaining, reserve)
	if e.refreshView != nil && (used > 0 || err == nil) {
		e.refreshView()
	}
	if deferred {
		p.historyWideNext = true
	}
	// A legacy deferral may also arise after ordinary current work: the
	// next sweep detects it and reserves a whole opportunity.
	logger.Logger.Info("Current PR projection turn", zap.Int("allowance_used", used), zap.Bool("completed_without_refusal", err == nil))
	if r.stopAfterCurrentTurn(ctx, err, !hasHistory, tiny, used) {
		return historyStopped, true
	}
	if s.shared.remaining < s.fullBudget {
		return historyResidualTurn, true
	}
	return historyWholeTurn, true
}

func (r *RunReconciler) stopAfterCurrentTurn(ctx context.Context, err error, historyEmpty, tiny bool, used int) bool {
	if errors.Is(err, currentpr.ErrSharedBackoff) {
		r.applyCurrentGraphQLBackoff(nil, nil)
		return true
	}
	if errors.Is(err, currentpr.ErrInvalidDispatchAccounting) || ctx.Err() != nil || r.externalTime().Before(r.retryAt) {
		return true
	}
	return historyEmpty || (tiny && used > 0)
}

// runExternalTwoRequestTurn alternates whole ordinary allowances only at
// the two-dispatch edge. Existing exact deferred turns are served beforehand.
func (r *RunReconciler) runExternalTwoRequestTurn(ctx context.Context, e *externalCheckReconciler, state externalSweepScope) {
	if !e.tinyHistoryNext {
		e.tinyHistoryNext = true
		r.runExternalOrdinaryTurn(ctx, e, state)
		return
	}
	shared, fullBudget := state.shared, state.fullBudget
	// Two dispatches cannot be split into two usable cold identity
	// lookups. Give history a full ordinary turn; if it has no work,
	// allow priority to use the otherwise idle budget.
	e.tinyHistoryNext = false
	if e.historyDeferred != nil && r.serveExternalWide(ctx, e, state, e.historyDeferred) {
		return
	}
	if r.runExternalHistory(ctx, e, state) || shared.remaining != fullBudget {
		return
	}
	if e.priorityDeferred == nil {
		r.runExternalPriority(ctx, e, state)
	}
}

// runExternalOrdinaryTurn retains the shared priority/history/maintenance
// sequence, including the idle full-width historical deferral opportunity.
func (r *RunReconciler) runExternalOrdinaryTurn(ctx context.Context, e *externalCheckReconciler, state externalSweepScope) {
	shared, fullBudget := state.shared, state.fullBudget
	if e.priorityDeferred == nil && r.runExternalPriority(ctx, e, state) {
		return
	}
	if e.historyDeferred != nil {
		// Give recent/current work one ordinary turn between history-only
		// wide turns; if no request was used, serve the idle full slice.
		if shared.remaining == fullBudget && e.priorityDeferred == nil {
			if r.serveExternalWide(ctx, e, state, e.historyDeferred) {
				return
			}
		}
		if e.historyDeferred != nil {
			return
		}
	}
	if r.runExternalHistory(ctx, e, state) {
		return
	}
	r.runExternalTerminalMaintenance(ctx, e, state)
}

// externalSweepScope shares one bounded transport and cache across the
// independently scheduled lanes. None may create another API budget.
type externalSweepScope struct {
	now         time.Time
	upper       int64
	policy      database.ExternalCheckVerificationSchedule
	client      *http.Client
	shared      *cappedExternalCheckTransport
	cache       *externalSweepCache
	fullBudget  int
	currentOnly bool
}

// serveExternalWide revalidates an exact deferred revision. Wide sweeps end
// after one attempt, so residual requests cannot monopolize the next turn.
func (r *RunReconciler) serveExternalWide(ctx context.Context, e *externalCheckReconciler, s externalSweepScope, d *externalDeferredCheck) bool {
	now, policy, client, shared, fullBudget, cache := s.now, s.policy, s.client, s.shared, s.fullBudget, s.cache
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
	advance, _ := r.processExternalCheckCandidate(ctx, deferred[0], client, shared.remaining, fullBudget, d.priority, cache)
	if advance {
		e.clearDeferred(d)
	}
	return true
}

// runExternalPriority preserves a reserved historical slice and the current
// upper-bound view independently of the historical frozen cursor.
func (r *RunReconciler) runExternalPriority(ctx context.Context, e *externalCheckReconciler, s externalSweepScope) bool {
	now, upper, policy, client, shared, fullBudget, cache := s.now, s.upper, s.policy, s.client, s.shared, s.fullBudget, s.cache
	priorityLimit := max(1, fullBudget/2)
	if fullBudget == 2 {
		// The alternating ordinary history turn reserves the entire next
		// two-request allowance; a one-request priority cap cannot verify
		// even a terminal check with an uncached repository identity.
		priorityLimit = fullBudget
	}
	// The priority lane sees the current upper bound, independent of the
	// frozen historical cursor. Its nested cap reserves approximately half the actual
	// dispatches for fair historical progress, including redirects.
	priorityPolicy := policy
	priorityHorizon := saturatedDouble(r.interval)
	if fullBudget > externalCheckRequestBudget {
		priorityHorizon = saturatedDouble(priorityHorizon)
	}
	priorityPolicy.PrioritySince = now.Add(-priorityHorizon)
	priorityPolicy.PreferActive = e.preferActive
	e.preferActive = !e.preferActive
	priority, err := e.store.ListExternalCheckScheduledCandidates(ctx, now, now.Add(-r.interval), 0, upper, fullBudget, r.host == "github.com", priorityPolicy)
	if err != nil {
		logger.Logger.Warn("Failed to select priority external verification candidates", zap.Error(err))
	}
	cache.register(r, priority)
	priority = groupExternalPriorityCandidates(priority)
	priorityBudget := &cappedExternalCheckTransport{next: shared, remaining: min(priorityLimit, shared.remaining)}
	client.Transport = priorityBudget
	for _, c := range priority {
		if ctx.Err() != nil || r.externalTime().Before(r.retryAt) {
			return true
		}
		// Use one whole small quota-derived priority slice even when it
		// is less than four requests. A partial attempt gets the same
		// exact wide opportunity; avoid an extra tiny tail afterward.
		if e.isDeferred(c.Revision) {
			continue
		}
		if priorityBudget.remaining < min(4, priorityLimit) {
			break
		}
		_, stop := r.processExternalCheckCandidate(ctx, c, client, priorityBudget.remaining, fullBudget, true, cache)
		if stop {
			return true
		}
	}
	return false
}

// runExternalHistory returns true when the historical turn cannot continue.
// Cursor advancement and exact deferral remain tied to actual attempts.
func (r *RunReconciler) runExternalHistory(ctx context.Context, e *externalCheckReconciler, s externalSweepScope) bool {
	now, policy, client, shared, fullBudget, cache := s.now, s.policy, s.client, s.shared, s.fullBudget, s.cache
	// Requery after priority writes; same revision already refreshed is no
	// longer eligible. Priority-failed revisions are cooled, not replayed.
	if ctx.Err() != nil || r.externalTime().Before(r.retryAt) {
		return true
	}
	candidates, err := e.store.ListExternalCheckScheduledCandidates(ctx, now, now.Add(-r.interval), e.cursor, e.upperID, fullBudget, r.host == "github.com", policy)
	if err != nil {
		logger.Logger.Warn("Failed to select historical external verification candidates", zap.Error(err))
		return true
	}
	cache.register(r, candidates)
	client.Transport = shared
	for _, c := range candidates {
		if ctx.Err() != nil || r.externalTime().Before(r.retryAt) || shared.remaining < 2 {
			return true
		}
		if e.isDeferred(c.Revision) {
			// The nested priority slice already attempted this revision;
			// avoid a second partial lookup in this sweep. Other history
			// must still make progress before the next full-budget attempt.
			e.cursor = c.State.FirstObservationID
			continue
		}
		advance, stop := r.processExternalCheckCandidate(ctx, c, client, shared.remaining, fullBudget, false, cache)
		if advance {
			e.cursor = c.State.FirstObservationID
		}
		if stop || !advance || e.historyDeferred != nil {
			return true
		}
	}
	if len(candidates) < fullBudget || e.cursor >= e.upperID {
		e.cursor, e.upperID = 0, 0
	}

	return false
}

// runExternalTerminalMaintenance uses only otherwise-spare capacity for at
// most one old terminal confirmation, never an active-lane wide slot.
func (r *RunReconciler) runExternalTerminalMaintenance(ctx context.Context, e *externalCheckReconciler, s externalSweepScope) {
	now, upper, policy, client, shared, cache := s.now, s.upper, s.policy, s.client, s.shared, s.cache
	// Old exact-revision terminal evidence is retained and may be refreshed,
	// but never consumes the priority or historical working queues. At most
	// one such recheck is attempted from otherwise unused capacity, with its
	// own cursor. During sustained load last-confirmed terminal evidence can
	// stay old; the UI explicitly does not treat it as current.
	if shared.remaining < 4 || ctx.Err() != nil || r.externalTime().Before(r.retryAt) {
		return
	}
	if e.terminalCursor >= upper {
		e.terminalCursor = 0
	}
	terminalPolicy := policy
	terminalPolicy.SkipTerminalRefresh = false
	terminalPolicy.OnlyTerminalRefresh = true
	terminal, err := e.store.ListExternalCheckScheduledCandidates(ctx, now, now.Add(-r.interval), e.terminalCursor, upper, 1, r.host == "github.com", terminalPolicy)
	if err != nil {
		logger.Logger.Warn("Failed to select terminal maintenance candidate", zap.Error(err))
		return
	}
	if len(terminal) == 0 {
		e.terminalCursor = 0
		return
	}
	// Do not assign a priority/history wide slot from optional maintenance.
	// A terminal recheck that cannot complete in the spare slice remains
	// last-known evidence and is cooled, not synthesized.
	advance, _ := r.processExternalCheckCandidate(ctx, terminal[0], client, shared.remaining, shared.remaining, false, cache)
	if advance {
		e.terminalCursor = terminal[0].State.FirstObservationID
	}
}

// Process one bounded immutable observation revision. A whole/priority slice
// exhausted by redirects must not permanently pin the historical cursor;
// defer it as unverified without advancing a small tail that can fit next sweep.
func (r *RunReconciler) processExternalCheckCandidate(ctx context.Context, c database.ExternalCheckVerificationCandidate, client *http.Client, startRemaining, fullBudget int, priority bool, cache *externalSweepCache) (advance, stop bool) {
	e := r.external
	if until, ok := e.failedUntil[c.Revision]; ok && r.externalTime().Before(until) {
		return true, false
	}
	delete(e.failedUntil, c.Revision)
	cache.attempts++
	startDispatches := externalWireDispatches(client.Transport)
	verified, err := r.verifyExternalCheckSnapshot(ctx, c, client, true, cache)
	wallExhausted := errors.Is(context.Cause(ctx), errExternalCheckSweepDeadline)
	if (ctx.Err() != nil && !wallExhausted) || r.externalTime().Before(r.retryAt) {
		return false, true
	}
	if wallExhausted {
		return r.handleExternalWallDeadline(e, c, startRemaining, fullBudget, priority)
	}
	if errors.Is(err, errExternalCheckRateReserve) {
		return false, true
	}
	effectiveExhausted := errors.Is(err, errExternalCheckEffectiveBudget)
	if effectiveExhausted && startDispatches >= 0 && startDispatches == externalWireDispatches(client.Transport) {
		// Nothing was delegated for this revision. Do not claim a partial
		// attempt or consume the next sweep's wide slot; ordinary work
		// can resume at this unchanged cursor after the cap resets.
		return false, true
	}
	if effectiveExhausted || errors.Is(err, errExternalCheckBudget) {
		advance, stop := r.handleExternalTransportBudget(e, c, startRemaining, fullBudget, priority)
		// Unlike an exhausted nested lane, a tightened wire cap leaves no
		// dispatches for other lanes this sweep. Retain the exact partial
		// deferral or full-width cooldown, but stop the sweep now.
		return advance, stop || effectiveExhausted
	}
	if err != nil {
		r.recordExternalVerificationFailure(e, c, err)
		return true, false
	}
	r.storeExternalVerification(ctx, e, c, verified, cache)
	return true, false
}

// A wall deadline and a transport budget exhaustion have different scheduling
// consequences; keep their lane advancement and cooldown policy separate.
func (r *RunReconciler) handleExternalWallDeadline(e *externalCheckReconciler, c database.ExternalCheckVerificationCandidate, startRemaining, fullBudget int, priority bool) (advance, stop bool) {
	// Wall expiry is not proof that the transport cap was reached.
	// A partial lane still receives its exact wide opportunity; a full
	// time-limited attempt advances with a short cooldown, not a
	// synthesized conclusion or definitive quota exhaustion.
	if startRemaining < fullBudget {
		advance := e.deferFullBudget(c, priority)
		logger.Logger.Warn("External verification deferred by wall deadline", zap.Int64("check_run_id", c.State.Observation.Event.CheckRun.ID))
		return advance, true
	}
	e.rememberFailure(c.Revision, r.externalTime().Add(min(r.interval, time.Minute)))
	logger.Logger.Warn("External verification full-width wall deadline", zap.Int64("check_run_id", c.State.Observation.Event.CheckRun.ID))
	return true, true
}

func (r *RunReconciler) handleExternalTransportBudget(e *externalCheckReconciler, c database.ExternalCheckVerificationCandidate, startRemaining, fullBudget int, priority bool) (advance, stop bool) {
	if startRemaining < fullBudget {
		// The identity did not get the entire transport budget. Do not
		// classify or globally cool it; the owning lane has a reserved
		// full-width turn with exact revision revalidation.
		if e.deferFullBudget(c, priority) {
			logger.Logger.Warn("External verification deferred to a full transport slice", zap.Int64("check_run_id", c.State.Observation.Event.CheckRun.ID))
			return true, false
		}
		return false, false
	}
	e.rememberFailure(c.Revision, r.externalTime().Add(max(r.interval, time.Minute)))
	logger.Logger.Warn("External verification deferred by request budget", zap.Int64("check_run_id", c.State.Observation.Event.CheckRun.ID))
	return true, false
}

func (r *RunReconciler) recordExternalVerificationFailure(e *externalCheckReconciler, c database.ExternalCheckVerificationCandidate, err error) {
	e.rememberFailure(c.Revision, r.externalTime().Add(time.Hour))
	kind, stage, status := externalCheckFailureKind(err)
	fields := []zap.Field{zap.Int64("repository_id", c.State.Observation.Event.Repository.ID), zap.Int64("check_run_id", c.State.Observation.Event.CheckRun.ID), zap.String("reason", kind), zap.String("stage", stage)}
	if status != 0 {
		fields = append(fields, zap.Int("http_status", status))
	}
	logger.Logger.Warn("External check verification unavailable", fields...)
}

// Persist only the verified snapshot; view refresh is conditional on a write.
func (r *RunReconciler) storeExternalVerification(ctx context.Context, e *externalCheckReconciler, c database.ExternalCheckVerificationCandidate, verified models.ExternalCheckVerification, cache *externalSweepCache) {
	if verified.PRScope == "unknown" {
		e.rememberFailure(c.Revision, r.externalTime().Add(time.Hour))
	}
	wrote, err := e.store.StoreExternalCheckVerification(ctx, c, verified)
	if err != nil {
		logger.Logger.Warn("Failed to store separate external check verification", zap.Int64("check_run_id", verified.CheckRunID), zap.Error(err))
	} else if wrote {
		cache.stored++
		if e.refreshView != nil {
			e.refreshView()
		}
	}
}

// groupExternalPriorityCandidates keeps selection round-robin by repository at the database boundary; dispatch
// at most three of that repository's selected candidates together so its
// common repository/open-PR reads amortize without one repository taking the
// entire priority page ahead of others.
func groupExternalPriorityCandidates(candidates []database.ExternalCheckVerificationCandidate) []database.ExternalCheckVerificationCandidate {
	const batch = 3
	order := make([]int64, 0, len(candidates))
	groups := make(map[int64][]database.ExternalCheckVerificationCandidate)
	for _, c := range candidates {
		id := c.State.Observation.Event.Repository.ID
		if _, ok := groups[id]; !ok {
			order = append(order, id)
		}
		groups[id] = append(groups[id], c)
	}
	result := make([]database.ExternalCheckVerificationCandidate, 0, len(candidates))
	for len(result) < len(candidates) {
		for _, id := range order {
			n := min(batch, len(groups[id]))
			result = append(result, groups[id][:n]...)
			groups[id] = groups[id][n:]
		}
	}
	return result
}
