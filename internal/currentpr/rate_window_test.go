package currentpr

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
)

// Synthetic GraphQL-body reset skew is a conditional guard, not an observed
// live GraphQL anomaly.
func TestCurrentGraphQLFutureResetSkewCannotExpand(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	reset := now.Add(time.Hour)
	blob := func(c, l, r int, x time.Time) []byte {
		return batchBody(t, map[string]json.RawMessage{}, RateEvidence{Cost: c, Limit: l, Remaining: r, ResetAt: x}, nil)
	}
	for _, tc := range []struct {
		name    string
		shift   time.Duration
		elapsed time.Duration
		want    int
	}{
		{"same-reset-positive", 0, time.Second, 1},
		{"earlier-future-one-second", -time.Second, time.Second, 1},
		{"later-future-one-second", time.Second, time.Second, 1},
		{"new-window-after-prior-expiry", time.Hour, time.Hour + time.Second, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var w Worker
			if !w.observeRate(blob(2, 5000, 1003, reset), now) || w.aliasAllowance(now, 0) != 1 {
				t.Fatal("prior baseline")
			}
			at := now.Add(tc.elapsed)
			if !w.observeRate(blob(1, 5000, 1002, reset.Add(tc.shift)), at) {
				t.Fatal("unexpected observation refusal")
			}
			got := w.aliasAllowance(at, 0)
			t.Logf("synthetic reset shift=%s prior_remaining=1003 cost=2; next_remaining=1002 cost=1; actual aliases=%d want=%d actual_cost_ceiling=%d", tc.shift, got, tc.want, w.rateCostCeiling)
			if got != tc.want {
				t.Fatalf("future overlapping window must not increase alias authority: got %d want %d", got, tc.want)
			}
		})
	}
}

func TestCurrentGraphQLFutureResetSkewCannotWidenDispatch(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	reset := now.Add(time.Hour)
	var w Worker
	prior := batchBody(t, map[string]json.RawMessage{}, RateEvidence{Cost: 2, Limit: 5000, Remaining: 1003, ResetAt: reset}, nil)
	next := batchBody(t, map[string]json.RawMessage{}, RateEvidence{Cost: 1, Limit: 5000, Remaining: 1002, ResetAt: reset.Add(-time.Second)}, nil)
	if !w.observeRate(prior, now) || w.aliasAllowance(now, 0) != 1 || !w.observeRate(next, now.Add(time.Second)) {
		t.Fatal("prior/next rate evidence")
	}
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}, {ID: int64(beta.FullDatabaseID), Name: beta.NameWithOwner}}}
	aliases := 0
	used, err := w.Advance(context.Background(), inv, func(_ context.Context, req BatchRequest, remaining int) (BatchPage, error) {
		if remaining != 1 {
			t.Fatal("unexpected physical dispatch allowance", remaining)
		}
		aliases = len(req.Aliases)
		data := map[string]json.RawMessage{}
		for i, a := range req.Aliases {
			switch req.Variables[fmt.Sprintf("name%d", i)] {
			case "alpha":
				data[a] = repoPage(t, alpha, 0, false, "")
			case "beta":
				data[a] = repoPage(t, beta, 0, false, "")
			default:
				t.Fatal("unexpected synthetic repo")
			}
		}
		return BatchPage{ActualDispatches: 1, Body: batchBody(t, data, RateEvidence{Cost: 1, Limit: 5000, Remaining: 1001, ResetAt: reset.Add(-time.Second)}, nil)}, nil
	}, func() time.Time { return now.Add(time.Second) }, 30*time.Minute, 1, 0, nil)
	if err != nil || used != 1 {
		t.Fatal(used, err)
	}
	t.Logf("synthetic bounded actual reader dispatched=%d aliases=%d", used, aliases)
	if aliases != 1 {
		t.Fatalf("actual next request widened to %d aliases; old cost ceiling permitted only one", aliases)
	}
}

func rateWindowObservation(t *testing.T, w *Worker, at, reset time.Time, cost, limit, remaining int) bool {
	t.Helper()
	return w.observeRate(batchBody(t, map[string]json.RawMessage{}, RateEvidence{Cost: cost, Limit: limit, Remaining: remaining, ResetAt: reset}, nil), at)
}

func TestCurrentGraphQLRateWindowFixedAnchorAndLatestQualifiedReset(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	anchor := now.Add(time.Hour)
	var w Worker
	if !rateWindowObservation(t, &w, now, anchor, 2, 5000, 1005) ||
		!rateWindowObservation(t, &w, now, anchor.Add(time.Second), 1, 5000, 1004) {
		t.Fatal("qualified overlap")
	}
	if rateWindowObservation(t, &w, now, anchor.Add(2*time.Second), 1, 5000, 4999) ||
		w.rateTrusted || w.rate.Remaining != 1004 || w.rateCostCeiling != 2 ||
		!w.rate.ResetAt.Equal(anchor.Add(time.Second)) || w.aliasAllowance(now, 0) != 1 || w.aliasAllowance(now, 1) != 0 {
		t.Fatal("contradictory reset created authority or rolling anchor", w.rate, w.rateTrusted)
	}
	if !rateWindowObservation(t, &w, now, anchor.Add(-time.Second), 1, 5000, 4998) ||
		w.rate.Remaining != 1004 || w.rateCostCeiling != 2 || !w.rate.ResetAt.Equal(anchor.Add(time.Second)) {
		t.Fatal("qualified earlier skew must not move effective expiry or enlarge reserve", w.rate)
	}
	if rateWindowObservation(t, &w, anchor, anchor.Add(time.Hour), 1, 5000, 4997) || w.rateTrusted || w.aliasAllowance(anchor, 0) != 1 {
		t.Fatal("original reset reached, effective window still overlaps", w.rate)
	}
	if !rateWindowObservation(t, &w, anchor.Add(time.Second), anchor.Add(time.Hour), 1, 5000, 4996) ||
		w.rate.Remaining != 4996 || w.rateCostCeiling != 1 || w.aliasAllowance(anchor.Add(time.Second), 0) != maxAliases {
		t.Fatal("genuine rollover cannot recover", w.rate)
	}
}

func TestCurrentGraphQLRateWindowSameAnchorAfterEarliestReset(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	anchor := now.Add(time.Hour)
	var w Worker
	if !rateWindowObservation(t, &w, now, anchor, 2, 5000, 1003) ||
		!rateWindowObservation(t, &w, anchor, anchor.Add(time.Second), 1, 5000, 4999) ||
		w.rate.Remaining != 1003 || w.rateCostCeiling != 2 || w.aliasAllowance(anchor, 0) != 1 {
		t.Fatal("newly observed bounded skew at original expiry is not a distinct window", w.rate)
	}
}

func TestCurrentGraphQLRateWindowMixedLimitLatchAndReserve(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	anchor := now.Add(time.Hour)
	var w Worker
	if !rateWindowObservation(t, &w, now, anchor, 2, 5000, 1203) ||
		rateWindowObservation(t, &w, now, anchor.Add(time.Second), 1, 6000, 4999) ||
		!w.mixedRate || w.rateTrusted || w.rate.Limit != 6000 || w.rate.Remaining != 1203 || w.rateCostCeiling != 2 {
		t.Fatal("mixed overlap increased authority", w.rate)
	}
	if rateWindowObservation(t, &w, now, anchor, 1, 5000, 1200) || !w.mixedRate ||
		w.rate.Limit != 6000 || w.rate.Remaining != 1200 || w.aliasAllowance(now, 0) != 0 {
		t.Fatal("mixed latch or explicit reserve lost", w.rate)
	}
	if rateWindowObservation(t, &w, now, anchor.Add(5*time.Second), 1, 5000, 4999) ||
		w.rate.Remaining != 1200 || w.aliasAllowance(now, 0) != 0 {
		t.Fatal("unqualified later reset must not restore exhausted reserve", w.rate)
	}
	if !rateWindowObservation(t, &w, anchor.Add(time.Second), anchor.Add(time.Hour), 1, 5000, 4999) ||
		w.mixedRate || w.rate.Limit != 5000 || w.aliasAllowance(anchor.Add(time.Second), 0) != maxAliases {
		t.Fatal("genuine rollover should clear old mixed reserve", w.rate)
	}
}

func TestCurrentGraphQLRateWindowUnqualifiedResetStillTightensReserve(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	anchor := now.Add(time.Hour)
	var w Worker
	if !rateWindowObservation(t, &w, now, anchor, 1, 5000, 3000) ||
		rateWindowObservation(t, &w, now, anchor.Add(time.Minute), 3, 6000, 1200) ||
		!w.mixedRate || w.rateTrusted || w.rate.Remaining != 1200 || w.rate.Limit != 6000 ||
		w.rateCostCeiling != 3 || !w.rate.ResetAt.Equal(anchor) || w.aliasAllowance(now, 0) != 0 {
		t.Fatal("uncertain observation must tighten, never extend, authority", w.rate)
	}
}

func TestCurrentGraphQLShiftedRateReserveAndSharedStop(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	reset := now.Add(time.Hour)
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}}}
	clock := func() time.Time { return now }
	seed := func(remaining int) Worker {
		var w Worker
		if !w.observeRate(batchBody(t, map[string]json.RawMessage{}, RateEvidence{Cost: 2, Limit: 5000, Remaining: remaining, ResetAt: reset}, nil), now) {
			t.Fatal("prior rate")
		}
		return w
	}
	t.Run("exhausted-overlap-never-dispatches", func(t *testing.T) {
		w := seed(1003)
		for _, rate := range []RateEvidence{
			{Cost: 1, Limit: 5000, Remaining: 1000, ResetAt: reset.Add(-time.Second)},
			{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: reset.Add(time.Second)},
		} {
			if w.observeRate(batchBody(t, map[string]json.RawMessage{}, rate, nil), now) {
				t.Fatal("overlap restored exhausted reserve", w.rate)
			}
		}
		used, err := w.Advance(context.Background(), inv, func(context.Context, BatchRequest, int) (BatchPage, error) {
			t.Fatal("exhausted overlapping reserve must not delegate")
			return BatchPage{}, nil
		}, clock, time.Hour, 4, 1, nil)
		if used != 0 || err != nil {
			t.Fatal(used, err)
		}
	})
	t.Run("typed-shared-stop-dominates-overlap", func(t *testing.T) {
		w := seed(4999)
		used, err := w.Advance(context.Background(), inv, func(_ context.Context, req BatchRequest, remaining int) (BatchPage, error) {
			if remaining != 3 {
				t.Fatal("history reserve changed", remaining)
			}
			body := batchBody(t, map[string]json.RawMessage{}, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4998, ResetAt: reset.Add(time.Second)}, []map[string]any{{"type": "RATE_LIMITED", "path": []string{req.Aliases[0]}}})
			return BatchPage{Body: body, ActualDispatches: 1}, nil
		}, clock, time.Hour, 4, 1, nil)
		if used != 1 || err != ErrSharedBackoff || w.rateTrusted || w.rateCostCeiling != 2 || w.aliasAllowance(now, 1) != 0 {
			t.Fatal("shared stop or overlapping cost ceiling lost", used, err, w.rate)
		}
	})
}
