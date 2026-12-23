package services

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"go.uber.org/zap"
)

const externalCheckRequestBudget = 10
const maxExternalFailureCache = 1024

var errExternalCheckBudget = errors.New("external check verification request budget exhausted")

type externalCheckReconciliationStore interface {
	ExternalCheckVerificationUpperID(context.Context) (int64, error)
	ListExternalCheckVerificationCandidates(context.Context, time.Time, time.Time, int64, int64, int, bool) ([]database.ExternalCheckVerificationCandidate, error)
	StoreExternalCheckVerification(context.Context, database.ExternalCheckVerificationCandidate, models.ExternalCheckVerification) (bool, error)
}

type externalCheckReconciler struct {
	store           externalCheckReconciliationStore
	cursor, upperID int64
	failedUntil     map[int64]time.Time
}

// EnableExternalCheckVerification must be called before Run, and only by the
// explicit optional configuration path. It shares the native reconciler's
// interval, age cutoff, trusted API origin, client policy and rate-limit state.
func (r *RunReconciler) EnableExternalCheckVerification(store externalCheckReconciliationStore) error {
	if store == nil || r.external != nil {
		return fmt.Errorf("external verification requires one store before Run")
	}
	r.external = &externalCheckReconciler{store: store, failedUntil: make(map[int64]time.Time)}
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
func (r *RunReconciler) sweepExternalChecks(ctx context.Context) {
	e := r.external
	now := time.Now()
	if e == nil || ctx.Err() != nil || now.Before(r.retryAt) {
		return
	}
	if e.upperID == 0 {
		upper, err := e.store.ExternalCheckVerificationUpperID(ctx)
		if err != nil {
			logger.Logger.Warn("Failed to capture external check verification scan bound", zap.Error(err))
			return
		}
		if upper == 0 {
			return
		}
		e.upperID = upper
	}
	candidates, err := e.store.ListExternalCheckVerificationCandidates(ctx, now.Add(-r.minAge), now.Add(-max(r.minAge, r.interval)), e.cursor, e.upperID, externalCheckRequestBudget, r.host == "github.com")
	if err != nil {
		logger.Logger.Warn("Failed to select external check verification candidates", zap.Error(err))
		return
	}
	client := *r.client
	transport := client.Transport
	if transport == nil {
		// Fresh connections avoid automatic retries on reused, stale HTTP/1
		// connections; this does not disable transparent HTTP/2 retries.
		// No changes are made to the shared native client.
		if base, ok := http.DefaultTransport.(*http.Transport); ok {
			isolated := base.Clone()
			isolated.DisableKeepAlives = true
			defer isolated.CloseIdleConnections()
			transport = isolated
		} else {
			transport = http.DefaultTransport
		}
	}
	budget := &cappedExternalCheckTransport{next: transport, remaining: externalCheckRequestBudget}
	client.Transport = budget
	for _, c := range candidates {
		if ctx.Err() != nil || time.Now().Before(r.retryAt) || budget.remaining == 0 {
			return
		}
		if until, ok := e.failedUntil[c.Revision]; ok && time.Now().Before(until) {
			e.cursor = c.State.FirstObservationID
			continue
		}
		delete(e.failedUntil, c.Revision)
		verified, verifyErr := r.verifyExternalCheck(ctx, c, &client)
		if errors.Is(verifyErr, errExternalCheckBudget) || ctx.Err() != nil || time.Now().Before(r.retryAt) {
			// Do not advance a partially checked or throttled identity.
			return
		}
		if verifyErr != nil {
			// Do not store fabricated states for missing/inaccessible/invalid
			// API results. Cool down only this immutable observation revision.
			e.rememberFailure(c.Revision, time.Now().Add(time.Hour))
			kind, stage, status := externalCheckFailureKind(verifyErr)
			fields := []zap.Field{
				zap.Int64("repository_id", c.State.Observation.Event.Repository.ID),
				zap.Int64("check_run_id", c.State.Observation.Event.CheckRun.ID),
				zap.String("reason", kind), zap.String("stage", stage),
			}
			if status != 0 {
				fields = append(fields, zap.Int("http_status", status))
			}
			logger.Logger.Warn("External check verification unavailable", fields...)
		} else if _, err := e.store.StoreExternalCheckVerification(ctx, c, verified); err != nil {
			logger.Logger.Warn("Failed to store separate external check verification", zap.Int64("check_run_id", verified.CheckRunID), zap.Error(err))
		}
		e.cursor = c.State.FirstObservationID
	}
	if len(candidates) < externalCheckRequestBudget || e.cursor >= e.upperID {
		e.cursor, e.upperID = 0, 0
	}
}
