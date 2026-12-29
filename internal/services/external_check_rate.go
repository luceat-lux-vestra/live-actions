package services

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"
)

// The default ten-dispatch safety bound remains when quota evidence is absent.
// Expansion never exceeds 40 sequential dispatches per sweep (160/hour at the
// default cadence), one dispatch/second, or a 55-second wall-clock slice.
// A portion of the reported shared REST core quota is reserved for native
// reconciliation and other consumers; external verification never reserves it.
const (
	externalCheckMaxDispatch        = 40
	externalCheckExpandedMinCadence = 15 * time.Minute
	externalCheckExpandedWall       = 55 * time.Second
	externalCheckDispatchSpacing    = time.Second
)

var errExternalCheckSweepDeadline = errors.New("external verification wall-clock budget exhausted")
var errExternalCheckRateReserve = errors.New("external verification quota reserve reached")
var errExternalCheckEffectiveBudget = errors.New("external verification effective sweep budget exhausted")

type externalCoreRate struct {
	limit, remaining int64
	reset, observed  time.Time
	trusted          bool
	mixedLimit       bool
}

func parseExternalCoreRate(h http.Header, now time.Time) (externalCoreRate, bool) {
	var rate externalCoreRate
	if h.Get("X-RateLimit-Resource") != "core" ||
		len(h.Values("X-RateLimit-Resource")) != 1 ||
		len(h.Values("X-RateLimit-Limit")) != 1 ||
		len(h.Values("X-RateLimit-Remaining")) != 1 ||
		len(h.Values("X-RateLimit-Reset")) != 1 {
		return rate, false
	}
	limit, e1 := strconv.ParseInt(h.Get("X-RateLimit-Limit"), 10, 64)
	remaining, e2 := strconv.ParseInt(h.Get("X-RateLimit-Remaining"), 10, 64)
	reset, e3 := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64)
	at := time.Unix(reset, 0)
	if e1 != nil || e2 != nil || e3 != nil || limit <= 0 || remaining < 0 || remaining > limit || !at.After(now) || at.After(now.Add(2*time.Hour)) {
		return rate, false
	}
	return externalCoreRate{limit: limit, remaining: remaining, reset: at, observed: now, trusted: true}, true
}

func (r *RunReconciler) observeExternalCoreRate(h http.Header, now time.Time) {
	r.observeExternalCoreDispatch(h, now, false)
}

// observeExternalCoreDispatch accounts for a missing/non-core response once.
// The external wire transport already charged its delegated dispatch, including
// redirects and errors without a response. Native final responses have not.
func (r *RunReconciler) observeExternalCoreDispatch(h http.Header, now time.Time, alreadyCharged bool) {
	rate, ok := parseExternalCoreRate(h, now)
	if !ok {
		// Preserve a still-current low-water reserve guard even if a later
		// response omits headers. Missing evidence only revokes expansion.
		if r.externalCoreRate.reset.After(now) {
			r.externalCoreRate.trusted = false
			if !alreadyCharged {
				r.externalCoreRate.remaining = max(0, r.externalCoreRate.remaining-1)
			}
		} else {
			r.externalCoreRate = externalCoreRate{}
		}
		return
	}
	// A concurrent response may have an older remaining value. Never increase
	// the allowance within the same reset window on a larger reported number.
	if rate.reset.Equal(r.externalCoreRate.reset) {
		previous := r.externalCoreRate
		rate.remaining = min(rate.remaining, previous.remaining)
		// Incompatible limits within one reset window revoke expansion for
		// the rest of that window; retain the larger reserve, never a newly
		// reported larger remaining count. Reset-window changes clear it.
		rate.mixedLimit = previous.mixedLimit || rate.limit != previous.limit
		if rate.mixedLimit {
			rate.limit = max(rate.limit, previous.limit)
			rate.trusted = false
		}
	}
	r.externalCoreRate = rate
}

func (r *RunReconciler) externalDispatchAllowance(now time.Time) int {
	rate := r.externalCoreRate
	if rate.observed.IsZero() || !rate.reset.After(now) {
		return externalCheckRequestBudget
	}
	// Preserve at least 100 requests (or 20% of quota), even when a provider
	// has a smaller limit. The unknown/invalid-header case is distinct above.
	reserve := max(int64(100), rate.limit/5)
	available := max(int64(0), rate.remaining-reserve)
	if !rate.trusted || now.Sub(rate.observed) > max(r.interval, time.Minute) {
		return int(min(available, externalCheckRequestBudget))
	}
	// Smooth the allowance across the remaining reset window. Integer
	// division is conservative; no multiplication of untrusted header values.
	turns := int64(1 + (rate.reset.Sub(now)-1)/max(r.interval, time.Minute))
	allowance := available / turns
	if r.interval < externalCheckExpandedMinCadence {
		return int(min(allowance, externalCheckRequestBudget))
	}
	return int(min(allowance, externalCheckMaxDispatch))
}

type externalSweepTransport struct {
	next                                      http.RoundTripper
	r                                         *RunReconciler
	dispatchLimit, effectiveLimit, dispatched int
	last                                      time.Time
}

func newExternalSweepTransport(r *RunReconciler, next http.RoundTripper, limit int) *externalSweepTransport {
	return &externalSweepTransport{r: r, next: next, dispatchLimit: limit, effectiveLimit: limit}
}

// externalWireTransport finds the single wire transport under the existing
// nested lane caps. Native reconciliation has no such transport.
func externalWireTransport(transport http.RoundTripper) *externalSweepTransport {
	for {
		switch t := transport.(type) {
		case *externalSweepTransport:
			return t
		case *cappedExternalCheckTransport:
			transport = t.next
		default:
			return nil
		}
	}
}

// Each delegated response is observed exactly once on the wire, including
// redirects; native final responses continue to use the old client.
func externalOwnsRateObservation(transport http.RoundTripper) bool {
	return externalWireTransport(transport) != nil
}

// Count actual delegated calls, not nested cap admissions (which also count
// a refusal by the wire). A non-wire client has no dispatch evidence.
func externalWireDispatches(transport http.RoundTripper) int {
	if wire := externalWireTransport(transport); wire != nil {
		return wire.dispatched
	}
	return -1
}

func (t *externalSweepTransport) admit(now time.Time, graphQL bool) error {
	if t.dispatched >= t.dispatchLimit {
		return errExternalCheckBudget
	}
	// The fixed authorized GraphQL read has its own primary point
	// allowance. Only the shared physical turn limits it here.
	if graphQL {
		return nil
	}
	rate := t.r.externalCoreRate
	if rate.reset.After(now) && rate.remaining <= max(int64(100), rate.limit/5) {
		return errExternalCheckRateReserve
	}
	// The started sweep may lose its expanded allowance or tighten to a
	// smaller quota share without reaching the shared reserve floor.
	// Those caps are final for this sweep, not an indefinite reserve stop.
	if t.dispatched >= t.effectiveLimit || (t.dispatched >= externalCheckRequestBudget && !t.trustedRate(now)) {
		return errExternalCheckEffectiveBudget
	}
	return nil
}

func (t *externalSweepTransport) trustedRate(now time.Time) bool {
	rate := t.r.externalCoreRate
	return rate.trusted && !rate.observed.IsZero() && rate.reset.After(now) && now.Sub(rate.observed) <= t.r.interval
}

// tighten never increases a started sweep's cap. A smaller current allowance
// is for additional dispatches only; retain the remaining share across later
// reset-window turns. Missing headers/errors also revoke expansion this sweep.
func (t *externalSweepTransport) tighten(now time.Time) {
	remaining := t.r.externalDispatchAllowance(now)
	t.effectiveLimit = min(t.effectiveLimit, t.dispatched+remaining)
	if !t.trustedRate(now) {
		t.effectiveLimit = min(t.effectiveLimit, externalCheckRequestBudget)
	}
}

func (t *externalSweepTransport) pace(ctx context.Context) error {
	if (t.dispatchLimit <= externalCheckRequestBudget && (t.r.external == nil || t.r.external.current == nil)) || t.last.IsZero() {
		return ctx.Err()
	}
	wait := externalCheckDispatchSpacing - t.r.externalTime().Sub(t.last)
	if wait <= 0 {
		return ctx.Err()
	}
	if t.r.externalDispatchWait != nil {
		return t.r.externalDispatchWait(ctx, wait)
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (t *externalSweepTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	graphQL := t.r.isCurrentGraphQLDispatch(req)
	if err := t.admit(t.r.externalTime(), graphQL); err != nil {
		return nil, err
	}
	if err := t.pace(req.Context()); err != nil {
		return nil, err
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	now := t.r.externalTime()
	if err := t.admit(now, graphQL); err != nil {
		return nil, err
	}
	t.dispatched++
	// The optional fixed GraphQL read shares the physical/wall/secondary
	// transport budget, but is not a REST core request nor a REST-header
	// observation. The GraphQL worker validates its own primary points.
	if graphQL {
		t.last = now
		return t.next.RoundTrip(req)
	}
	rate := t.r.externalCoreRate
	if rate.reset.After(now) {
		t.r.externalCoreRate.remaining = max(0, rate.remaining-1)
	}
	t.last = now
	resp, err := t.next.RoundTrip(req)
	// A response and a no-response transport failure both settle exactly one
	// delegated attempt. Accounted missing evidence revokes expansion without
	// charging that request twice. Retry/backoff remains in the shared client.
	var h http.Header
	if resp != nil && err == nil {
		h = resp.Header
	}
	t.r.observeExternalCoreDispatch(h, t.r.externalTime(), true)
	t.tighten(t.r.externalTime())
	return resp, err
}

func externalSweepContext(ctx context.Context, dispatchLimit int) (context.Context, context.CancelFunc) {
	if dispatchLimit > externalCheckRequestBudget {
		return context.WithTimeoutCause(ctx, externalCheckExpandedWall, errExternalCheckSweepDeadline)
	}
	return context.WithCancel(ctx)
}

func isExternalSweepBudgetError(err error) bool {
	return errors.Is(err, errExternalCheckBudget) || errors.Is(err, errExternalCheckEffectiveBudget) || errors.Is(err, errExternalCheckRateReserve)
}

func (r *RunReconciler) externalTime() time.Time {
	if r.externalClock != nil {
		return r.externalClock()
	}
	return time.Now()
}
