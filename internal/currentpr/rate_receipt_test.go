package currentpr

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func runtimeRatePage(t *testing.T, limit, remaining int, reset time.Time, header *HeaderRateEvidence) BatchPage {
	t.Helper()
	return BatchPage{
		Body:              batchBody(t, map[string]json.RawMessage{}, RateEvidence{Cost: 2, Limit: limit, Remaining: remaining, ResetAt: reset}, nil),
		RequireRateHeader: true, RateHeader: header,
	}
}

func runtimeRateReceipt(limit, remaining int, reset time.Time) *HeaderRateEvidence {
	return &HeaderRateEvidence{Limit: limit, Remaining: remaining, ResetAt: reset}
}

func runtimeRateWindow() (time.Time, time.Time) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	return now, now.Add(time.Hour)
}

func TestRuntimeGraphQLQuotaMissingHeaderRetainsLowWater(t *testing.T) {
	now, reset := runtimeRateWindow()
	var w Worker
	if w.observePageRate(runtimeRatePage(t, 5000, 1002, reset, nil), now) || w.rateTrusted || !w.rateWindowAnchor.IsZero() || w.rate.Remaining != 1002 || w.aliasAllowance(now, 1) != 0 {
		t.Fatalf("missing header created expansion: %+v", w)
	}
	later := now.Add(time.Second)
	if !w.observePageRate(runtimeRatePage(t, 5000, 4900, reset, runtimeRateReceipt(5000, 4900, reset)), later) || w.rate.Remaining != 1002 || w.aliasAllowance(later, 0) != 1 {
		t.Fatalf("typed replacement discarded body low water: %+v", w)
	}
}

func TestRuntimeGraphQLQuotaDisputedWindowCannotBeCleared(t *testing.T) {
	now, reset := runtimeRateWindow()
	var w Worker
	if !w.observePageRate(runtimeRatePage(t, 5000, 4800, reset, runtimeRateReceipt(5000, 4700, reset)), now) || w.rate.Remaining != 4700 {
		t.Fatal("matching evidence should take lower balance")
	}
	if w.observePageRate(runtimeRatePage(t, 5000, 4900, reset, runtimeRateReceipt(5000, 2000, reset.Add(-20*time.Minute))), now.Add(time.Second)) || !w.rateWindowDisputed || w.rate.Remaining != 2000 || w.rateTrusted {
		t.Fatalf("contradiction failed to retain lower balance and latch: %+v", w)
	}
	if w.observePageRate(runtimeRatePage(t, 5000, 4900, reset, runtimeRateReceipt(5000, 4900, reset)), now.Add(2*time.Second)) || w.rate.Remaining != 2000 || w.aliasAllowance(now.Add(2*time.Second), 1) != 0 {
		t.Fatal("later agreement incorrectly cleared established-window dispute")
	}
	if !w.observePageRate(runtimeRatePage(t, 5000, 4900, reset.Add(time.Hour), runtimeRateReceipt(5000, 4900, reset.Add(time.Hour))), reset.Add(time.Second)) || !w.rateTrusted {
		t.Fatal("qualified rollover did not recover")
	}
}

func TestRuntimeGraphQLQuotaImplausibleBodyRetainsDispute(t *testing.T) {
	now, reset := runtimeRateWindow()
	var w Worker
	if !w.observePageRate(runtimeRatePage(t, 5000, 4900, reset, runtimeRateReceipt(5000, 4900, reset)), now) {
		t.Fatal("baseline")
	}
	if w.observePageRate(runtimeRatePage(t, 5000, 4000, now.Add(3*time.Hour), nil), now.Add(time.Second)) ||
		!w.rateWindowDisputed || !w.rate.ResetAt.Equal(reset) {
		t.Fatalf("prior implausible-body latch lost: %+v", w)
	}
	if w.observePageRate(runtimeRatePage(t, 5000, 4900, reset, runtimeRateReceipt(5000, 4900, reset)), now.Add(2*time.Second)) {
		t.Fatal("later qualified pair must not clear previous implausible-body dispute")
	}
}

func TestRuntimeGraphQLQuotaLowHeaderSurvivesHighBody(t *testing.T) {
	now, reset := runtimeRateWindow()
	var w Worker
	if w.observePageRate(runtimeRatePage(t, 5000, 4900, reset, runtimeRateReceipt(5000, 50, reset)), now) || w.rate.Remaining != 50 || w.aliasAllowance(now.Add(time.Minute), 0) != 0 {
		t.Fatalf("header reserve lost: %+v", w)
	}
	if w.observePageRate(runtimeRatePage(t, 5000, 4900, reset, runtimeRateReceipt(5000, 4900, reset)), now.Add(time.Minute)) || w.rate.Remaining != 50 || w.aliasAllowance(now.Add(time.Minute), 0) != 0 {
		t.Fatal("same window improperly replenished")
	}
}

func TestRuntimeGraphQLQuotaHeaderOnlyCannotEstablishAuthority(t *testing.T) {
	now, reset := runtimeRateWindow()
	var w Worker
	page := BatchPage{Body: []byte(`{"data":{"rateLimit":{"cost":null}}}`), RequireRateHeader: true, RateHeader: runtimeRateReceipt(5000, 50, reset)}
	if w.observePageRate(page, now) || w.rateTrusted || !w.rateWindowAnchor.IsZero() || w.rate.Remaining != 50 || w.aliasAllowance(now, 0) != 0 {
		t.Fatalf("header-only restraint incorrect: %+v", w)
	}
}

// The actual HTTP adapter already rejects oversize bodies, but the worker
// also owns a bounded reader contract. A future/injected reader may hand it
// an over-limit response despite an independently qualified HTTP receipt.
func TestOversizedBoundedReaderRetainsQualifiedHeader(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	for _, refusal := range []error{nil, ErrSharedBackoff} {
		w := &Worker{}
		read := func(context.Context, BatchRequest, int) (BatchPage, error) {
			return BatchPage{Body: make([]byte, maxBody+1), RateHeader: runtimeRateReceipt(5000, 50, now.Add(time.Hour)), RequireRateHeader: true, ActualDispatches: 1}, refusal
		}
		used, aliases, expand, err := w.readQualifiedBatch(context.Background(), read, BatchRequest{}, 2, 0, 0, func() time.Time { return now })
		if used != 1 || aliases != nil || expand || err == nil || w.rateTrusted || w.rate.Remaining != 50 || w.aliasAllowance(now.Add(time.Minute), 0) != 0 {
			t.Fatalf("oversized body lost independent header: used=%d aliases=%v expansion=%v err=%v rate=%+v", used, aliases, expand, err, w.rate)
		}
	}
}
