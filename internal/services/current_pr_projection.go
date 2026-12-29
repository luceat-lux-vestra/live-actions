package services

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gateixeira/live-actions/internal/currentpr"
	"github.com/gateixeira/live-actions/internal/database"
)

type CurrentPRStore interface {
	ListCurrentPRRepositoryInventory(context.Context, []string) (database.CurrentPRRepositoryInventory, error)
	ListCurrentAppOwnership(context.Context, time.Time) ([]database.CurrentAppOwnership, error)
}

// Only RunReconciler's single worker mutates the projection. Request readers
// see an immutable completed-generation view and fresh local revision evidence;
// they cannot fetch GitHub or start a sweep.
type CurrentPRProjection struct {
	store         CurrentPRStore
	configured    []string
	clock         func() time.Time
	ttl, ownerAge time.Duration
	worker        currentpr.Worker
	digest        [32]byte
	hasDigest     bool
	view          atomic.Pointer[currentPRPublished]
	// If tiny, deferred-wide, or wall-stopped historical work needs the
	// entire next usable turn, alternate rather than starving it.
	historyWideNext, tinyHistoryNext, historyWallNext bool
	historyWallYieldCurrent                           bool
}

// Allocate the current lane without displacing a deferred full history
// opportunity or splitting a tiny allowance.
func (p *CurrentPRProjection) allocateTurn(hasHistory, deferred, tiny bool) (int, bool) {
	if p.historyWallNext {
		if hasHistory && !p.historyWallYieldCurrent {
			// Do not spend the promise before an actual history wire or a
			// completed scan with no remaining eligible candidate.
			return 0, false
		}
		// An unsuccessful reserved turn yields one current opportunity
		// before retrying history, including a current-only REST floor.
		p.historyWallYieldCurrent = false
		if hasHistory && !tiny {
			return 4, true
		}
		return 0, true
	}
	if hasHistory && deferred && p.historyWideNext {
		p.historyWideNext = false
		// Existing deferred history receives the whole physical allowance.
		return 0, false
	}
	if hasHistory && tiny && p.tinyHistoryNext {
		p.tinyHistoryNext = false
		return 0, false
	}
	if hasHistory && tiny {
		p.tinyHistoryNext = true
	}
	if hasHistory && !tiny {
		return 4, true
	}
	return 0, true
}

// Physical capacity is only useful if history can delegate a wire request
// before the shared wall expires. A promised history turn settles on actual
// history dispatch or a completed scan with no remaining eligible work. An
// unsuccessful whole turn yields one current opportunity before retrying.
func (p *CurrentPRProjection) settleHistoryWallTurn(ctx context.Context, transport http.RoundTripper, beforeHistory int, ranCurrent, scanComplete bool) {
	afterHistory := externalWireDispatches(transport)
	measured := beforeHistory >= 0 && afterHistory >= beforeHistory
	if p.historyWallNext {
		if measured && (afterHistory > beforeHistory || scanComplete) {
			p.historyWallNext, p.historyWideNext, p.tinyHistoryNext = false, false, false
			p.historyWallYieldCurrent = false
		} else if !ranCurrent {
			p.historyWallYieldCurrent = true
		}
		return
	}
	if measured && afterHistory == beforeHistory &&
		errors.Is(context.Cause(ctx), errExternalCheckSweepDeadline) {
		p.historyWallNext = true
	}
}

type currentPRPublished struct {
	view      *currentpr.View
	ownership [32]byte
}
type CurrentPROverview struct {
	Enabled          bool      `json:"enabled"`
	AsOf             time.Time `json:"as_of"`
	FreshnessSeconds int64     `json:"freshness_seconds"`
	currentpr.Summary
}

func NewCurrentPRProjection(store CurrentPRStore, configured []string, clock func() time.Time, ttl, ownerAge time.Duration) (*CurrentPRProjection, error) {
	if store == nil || clock == nil || ttl <= 0 || ownerAge <= 0 {
		return nil, fmt.Errorf("current PR projection requires local inventory and positive freshness")
	}
	names := []string{}
	for _, name := range configured {
		if n := strings.TrimSpace(name); n != "" {
			names = append(names, n)
		}
	}
	return &CurrentPRProjection{store: store, configured: names, clock: clock, ttl: ttl, ownerAge: ownerAge}, nil
}
func (p *CurrentPRProjection) ownership(ctx context.Context, now time.Time) (map[string]currentpr.AppReceipt, [32]byte, error) {
	apps, err := p.store.ListCurrentAppOwnership(ctx, now.Add(-p.ownerAge))
	if err != nil {
		return nil, [32]byte{}, err
	}
	receipts := map[string]currentpr.AppReceipt{}
	// The DB query returns only admitted, nonconflicting recent numeric
	// app identities. No GraphQL app slug alone can classify native.
	for _, app := range apps {
		// Only the existing native Actions predicate requires owner evidence.
		// Unrelated app changes must not invalidate all current samples.
		if app.ID <= 0 || app.Slug != "github-actions" || app.Owner == "" {
			continue
		}
		receipts[currentpr.AdmittedAppKey(app.ID)] = currentpr.AppReceipt{NumericID: app.ID, Slug: app.Slug, Owner: app.Owner, Admitted: true}
	}
	// JSON maps sort string keys, so unrelated row ordering cannot change
	// the fingerprint. New conflicting/expired evidence invalidates samples.
	encoded, err := json.Marshal(receipts)
	if err != nil {
		return nil, [32]byte{}, err
	}
	return receipts, sha256.Sum256(encoded), nil
}
func (p *CurrentPRProjection) advance(ctx context.Context, read currentpr.BoundedReader, wireBudget, reserve int) (int, error) {
	inv, err := p.store.ListCurrentPRRepositoryInventory(ctx, p.configured)
	if err != nil {
		return 0, err
	}
	receipts, digest, err := p.ownership(ctx, p.clock().UTC())
	if err != nil {
		return 0, err
	}
	if !p.hasDigest || digest != p.digest {
		p.worker.ResetOwnership()
		p.digest = digest
		p.hasDigest = true
		// Publish check invalidation immediately while retaining independently
		// qualified status samples at their original identity and age.
		p.view.Store(&currentPRPublished{view: p.worker.View(), ownership: digest})
	}
	used, err := p.worker.Advance(ctx, inv, read, p.clock, p.ttl, wireBudget, reserve, receipts)
	// The view contains only finalized generations, including explicitly
	// incomplete results. Never publish an unfinished mutable generation.
	p.view.Store(&currentPRPublished{view: p.worker.View(), ownership: digest})
	return used, err
}
func (p *CurrentPRProjection) Summary(ctx context.Context, repositoryID, appID int64, excludeNative bool) (CurrentPROverview, error) {
	now := p.clock().UTC()
	inv, err := p.store.ListCurrentPRRepositoryInventory(ctx, p.configured)
	if err != nil {
		return CurrentPROverview{}, err
	}
	v := p.view.Load()
	var view *currentpr.View
	ownershipCurrent := false
	if v != nil {
		view = v.view
		_, digest, ownerErr := p.ownership(ctx, now)
		ownershipCurrent = ownerErr == nil && digest == v.ownership
	}
	overview := view.Summary(inv, now, p.ttl, repositoryID, appID, excludeNative, ownershipCurrent)
	return CurrentPROverview{Enabled: true, AsOf: now, FreshnessSeconds: int64(p.ttl / time.Second), Summary: overview}, nil
}

// EnableCurrentPRProjection uses the existing explicit read-only token,
// native reconciler lifecycle and API origin. Initial qualified source is
// public-GitHub GraphQL; other hosts retain only legacy mode.
func (r *RunReconciler) EnableCurrentPRProjection(p *CurrentPRProjection) error {
	if p == nil || r.external == nil || r.external.current != nil || r.host != "github.com" || r.apiBase != "https://api.github.com" {
		return fmt.Errorf("current PR GraphQL projection requires existing public-GitHub reconciliation")
	}
	r.external.current = p
	return nil
}
