package currentpr

import (
	"encoding/json"
	"testing"
	"time"
)

func TestRuntimeGraphQLQuotaReceiptBounds(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	reset := now.Add(time.Hour)
	ratePage := func(limit, remaining int, reset time.Time, header *HeaderRateEvidence) BatchPage {
		return BatchPage{
			Body:              batchBody(t, map[string]json.RawMessage{}, RateEvidence{Cost: 2, Limit: limit, Remaining: remaining, ResetAt: reset}, nil),
			RequireRateHeader: true, RateHeader: header,
		}
	}
	receipt := func(limit, remaining int, reset time.Time) *HeaderRateEvidence {
		return &HeaderRateEvidence{Limit: limit, Remaining: remaining, ResetAt: reset}
	}
	t.Run("missing is not a reset authority and retains the low water", func(t *testing.T) {
		var w Worker
		if w.observePageRate(ratePage(5000, 1002, reset, nil), now) || w.rateTrusted || !w.rateWindowAnchor.IsZero() || w.rate.Remaining != 1002 || w.aliasAllowance(now, 1) != 0 {
			t.Fatalf("missing header created expansion: %+v", w)
		}
		later := now.Add(time.Second)
		if !w.observePageRate(ratePage(5000, 4900, reset, receipt(5000, 4900, reset)), later) || w.rate.Remaining != 1002 || w.aliasAllowance(later, 0) != 1 {
			t.Fatalf("typed replacement discarded body low water: %+v", w)
		}
	})
	t.Run("dispute cannot be cleared by later agreeing samples in same window", func(t *testing.T) {
		var w Worker
		if !w.observePageRate(ratePage(5000, 4800, reset, receipt(5000, 4700, reset)), now) || w.rate.Remaining != 4700 {
			t.Fatal("matching evidence should take lower balance")
		}
		if w.observePageRate(ratePage(5000, 4900, reset, receipt(5000, 2000, reset.Add(-20*time.Minute))), now.Add(time.Second)) || !w.rateWindowDisputed || w.rate.Remaining != 2000 || w.rateTrusted {
			t.Fatalf("contradiction failed to retain lower balance and latch: %+v", w)
		}
		if w.observePageRate(ratePage(5000, 4900, reset, receipt(5000, 4900, reset)), now.Add(2*time.Second)) || w.rate.Remaining != 2000 || w.aliasAllowance(now.Add(2*time.Second), 1) != 0 {
			t.Fatal("later agreement incorrectly cleared established-window dispute")
		}
		if !w.observePageRate(ratePage(5000, 4900, reset.Add(time.Hour), receipt(5000, 4900, reset.Add(time.Hour))), reset.Add(time.Second)) || !w.rateTrusted {
			t.Fatal("qualified rollover did not recover")
		}
	})
	t.Run("implausible body without header preserves prior window dispute", func(t *testing.T) {
		var w Worker
		if !w.observePageRate(ratePage(5000, 4900, reset, receipt(5000, 4900, reset)), now) {
			t.Fatal("baseline")
		}
		if w.observePageRate(ratePage(5000, 4000, now.Add(3*time.Hour), nil), now.Add(time.Second)) ||
			!w.rateWindowDisputed || !w.rate.ResetAt.Equal(reset) {
			t.Fatalf("prior implausible-body latch lost: %+v", w)
		}
		if w.observePageRate(ratePage(5000, 4900, reset, receipt(5000, 4900, reset)), now.Add(2*time.Second)) {
			t.Fatal("later qualified pair must not clear previous implausible-body dispute")
		}
	})
	t.Run("qualified low-water header survives next-turn high body", func(t *testing.T) {
		var w Worker
		if w.observePageRate(ratePage(5000, 4900, reset, receipt(5000, 50, reset)), now) || w.rate.Remaining != 50 || w.aliasAllowance(now.Add(time.Minute), 0) != 0 {
			t.Fatalf("header reserve lost: %+v", w)
		}
		if w.observePageRate(ratePage(5000, 4900, reset, receipt(5000, 4900, reset)), now.Add(time.Minute)) || w.rate.Remaining != 50 || w.aliasAllowance(now.Add(time.Minute), 0) != 0 {
			t.Fatal("same window improperly replenished")
		}
	})
	t.Run("header-only cannot establish cost or reset authority", func(t *testing.T) {
		var w Worker
		page := BatchPage{Body: []byte(`{"data":{"rateLimit":{"cost":null}}}`), RequireRateHeader: true, RateHeader: receipt(5000, 50, reset)}
		if w.observePageRate(page, now) || w.rateTrusted || !w.rateWindowAnchor.IsZero() || w.rate.Remaining != 50 || w.aliasAllowance(now, 0) != 0 {
			t.Fatalf("header-only restraint incorrect: %+v", w)
		}
	})
}
