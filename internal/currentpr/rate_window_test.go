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

type rateWindowSnapshot struct {
	remaining, limit, ceiling int
	reset                     time.Time
	trusted, mixed            bool
	cold, continued           int
}

type rateWindowStep struct {
	name     string
	at       time.Time
	incoming RateEvidence
	accepted bool
	want     rateWindowSnapshot
}

func rateWindowFixture() (now, anchor time.Time) {
	now = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	return now, now.Add(time.Hour)
}

func runRateWindowSteps(t *testing.T, steps []rateWindowStep) {
	t.Helper()
	var w Worker
	for _, step := range steps {
		r := step.incoming
		accepted := rateWindowObservation(t, &w, step.at, r.ResetAt, r.Cost, r.Limit, r.Remaining)
		got := rateWindowSnapshot{
			remaining: w.rate.Remaining, limit: w.rate.Limit, ceiling: w.rateCostCeiling, reset: w.rate.ResetAt,
			trusted: w.rateTrusted, mixed: w.mixedRate, cold: w.aliasAllowance(step.at, 0), continued: w.aliasAllowance(step.at, 1),
		}
		if accepted != step.accepted || got != step.want {
			t.Fatalf("%s: accepted=%t want=%t state=%+v want=%+v", step.name, accepted, step.accepted, got, step.want)
		}
	}
}

func TestCurrentGraphQLRateWindowFixedAnchorAndLatestQualifiedReset(t *testing.T) {
	now, anchor := rateWindowFixture()
	later := anchor.Add(time.Second)
	next := anchor.Add(time.Hour)
	runRateWindowSteps(t, []rateWindowStep{
		{"prior", now, RateEvidence{Cost: 2, Limit: 5000, Remaining: 1005, ResetAt: anchor}, true, rateWindowSnapshot{1005, 5000, 2, anchor, true, false, 2, 2}},
		{"qualified later overlap", now, RateEvidence{Cost: 1, Limit: 5000, Remaining: 1004, ResetAt: later}, true, rateWindowSnapshot{1004, 5000, 2, later, true, false, 2, 2}},
		{"qualified earlier overlap cannot increase low water", now, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: anchor.Add(-time.Second)}, true, rateWindowSnapshot{1004, 5000, 2, later, true, false, 2, 2}},
		{"contradictory drift cannot extend or unlock", now, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: anchor.Add(2 * time.Second)}, false, rateWindowSnapshot{1004, 5000, 2, later, false, false, 1, 0}},
		{"matching earlier observation retains dispute", now, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4998, ResetAt: anchor.Add(-time.Second)}, false, rateWindowSnapshot{1004, 5000, 2, later, false, false, 1, 0}},
		{"earliest reset reached but effective window overlaps", anchor, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4997, ResetAt: next}, false, rateWindowSnapshot{1004, 5000, 2, later, false, false, 1, 0}},
		{"genuine rollover", later, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4996, ResetAt: next}, true, rateWindowSnapshot{4996, 5000, 1, next, true, false, maxAliases, maxAliases}},
	})
}

func TestCurrentGraphQLRateWindowSameAnchorAfterEarliestReset(t *testing.T) {
	now, anchor := rateWindowFixture()
	later := anchor.Add(time.Second)
	runRateWindowSteps(t, []rateWindowStep{
		{"prior", now, RateEvidence{Cost: 2, Limit: 5000, Remaining: 1003, ResetAt: anchor}, true, rateWindowSnapshot{1003, 5000, 2, anchor, true, false, 1, 1}},
		{"newly observed bounded skew at earliest expiry is not distinct", anchor, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: later}, true, rateWindowSnapshot{1003, 5000, 2, later, true, false, 1, 1}},
	})
}

func TestCurrentGraphQLRateWindowMixedLimitLatchAndReserve(t *testing.T) {
	now, anchor := rateWindowFixture()
	later := anchor.Add(time.Second)
	next := anchor.Add(time.Hour)
	runRateWindowSteps(t, []rateWindowStep{
		{"prior", now, RateEvidence{Cost: 2, Limit: 5000, Remaining: 1203, ResetAt: anchor}, true, rateWindowSnapshot{1203, 5000, 2, anchor, true, false, maxAliases, maxAliases}},
		{"mixed overlap must not increase authority", now, RateEvidence{Cost: 1, Limit: 6000, Remaining: 4999, ResetAt: later}, false, rateWindowSnapshot{1203, 6000, 2, later, false, true, 1, 0}},
		{"mixed latch stops at explicit reserve", now, RateEvidence{Cost: 1, Limit: 5000, Remaining: 1200, ResetAt: anchor}, false, rateWindowSnapshot{1200, 6000, 2, later, false, true, 0, 0}},
		{"unqualified later reset cannot restore exhausted reserve", now, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: anchor.Add(5 * time.Second)}, false, rateWindowSnapshot{1200, 6000, 2, later, false, true, 0, 0}},
		{"genuine rollover clears mixed reserve", later, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: next}, true, rateWindowSnapshot{4999, 5000, 1, next, true, false, maxAliases, maxAliases}},
	})
}

func TestCurrentGraphQLRateWindowUnqualifiedResetStillTightensReserve(t *testing.T) {
	now, anchor := rateWindowFixture()
	runRateWindowSteps(t, []rateWindowStep{
		{"prior", now, RateEvidence{Cost: 1, Limit: 5000, Remaining: 3000, ResetAt: anchor}, true, rateWindowSnapshot{3000, 5000, 1, anchor, true, false, maxAliases, maxAliases}},
		{"uncertain observation tightens but never extends", now, RateEvidence{Cost: 3, Limit: 6000, Remaining: 1200, ResetAt: anchor.Add(time.Minute)}, false, rateWindowSnapshot{1200, 6000, 3, anchor, false, true, 0, 0}},
	})
}

func TestCurrentGraphQLRateWindowDisputedColdProbeRespectsObservedCost(t *testing.T) {
	now, anchor := rateWindowFixture()
	var w Worker
	if !rateWindowObservation(t, &w, now, anchor, 2, 5000, 1003) || rateWindowObservation(t, &w, now, anchor.Add(2*time.Second), 2, 5000, 1001) {
		t.Fatal("expected disputed observation with insufficient points above reserve")
	}
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}}}
	calls := 0
	used, err := w.Advance(context.Background(), inv, func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
		calls++
		data := map[string]json.RawMessage{req.Aliases[0]: repoPage(t, alpha, 0, false, "")}
		return BatchPage{Body: batchBody(t, data, RateEvidence{Cost: 2, Limit: 5000, Remaining: 999, ResetAt: anchor}, nil), ActualDispatches: 1}, nil
	}, func() time.Time { return now }, time.Hour, 1, 0, nil)
	if calls != 0 || used != 0 || err != nil || w.rate.Remaining != 1001 {
		t.Fatal("unaffordable cold probe delegated into reserve", calls, used, err, w.rate)
	}
}

func TestCurrentGraphQLRateWindowColdProbeAbsentExpiredAndUnusableEvidence(t *testing.T) {
	now, anchor := rateWindowFixture()
	var w Worker
	if w.aliasAllowance(now, 0) != 1 || w.aliasAllowance(now, 1) != 0 {
		t.Fatal("absent evidence cold discovery")
	}
	if !rateWindowObservation(t, &w, now, anchor, 2, 5000, 1001) || w.observeRate([]byte(`{"data":null}`), now) {
		t.Fatal("live cost and unusable evidence fixture")
	}
	if w.aliasAllowance(now, 0) != 0 || w.aliasAllowance(anchor, 0) != 1 || w.aliasAllowance(anchor, 1) != 0 {
		t.Fatal("live insufficient cost blocks, expired evidence permits one cold discovery")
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
