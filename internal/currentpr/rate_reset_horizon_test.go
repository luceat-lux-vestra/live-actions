package currentpr

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
)

func Test_observeRate_implausibleFirstResetRequiresPlausibleAnchor(t *testing.T) {
	now, anchor := rateWindowFixture()
	far := now.Add(24 * time.Hour)
	runRateWindowSteps(t, []rateWindowStep{
		{"far reset is not authority", now, RateEvidence{Cost: 2, Limit: 5000, Remaining: 4000, ResetAt: far}, false, rateWindowSnapshot{4000, 5000, 2, time.Time{}, false, false, 1, 0}},
		{"repeated far cannot increase numeric bounds", now.Add(time.Second), RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: far}, false, rateWindowSnapshot{4000, 5000, 2, time.Time{}, false, false, 1, 0}},
		{"first plausible actual anchor carries lower remaining and higher cost", now.Add(2 * time.Second), RateEvidence{Cost: 1, Limit: 5000, Remaining: 4900, ResetAt: anchor}, true, rateWindowSnapshot{4000, 5000, 2, anchor, true, false, maxAliases, maxAliases}},
	})
}

func Test_observeRate_unanchoredLowWaterBlocksColdUntilBoundedExpiry(t *testing.T) {
	now, _ := rateWindowFixture()
	far := now.Add(24 * time.Hour)
	var w Worker
	if rateWindowObservation(t, &w, now, far, 2, 5000, 1001) || rateWindowObservation(t, &w, now.Add(time.Hour), far, 1, 5000, 4999) {
		t.Fatal("unanchored rate is not expansion authority")
	}
	if !w.rate.ResetAt.IsZero() || !w.rateWindowAnchor.IsZero() || w.rate.Remaining != 1001 || w.rateCostCeiling != 2 {
		t.Fatal("known numeric bounds without a qualified reset", w.rate)
	}
	if w.aliasAllowance(now.Add(2*time.Hour-time.Second), 0) != 0 || w.aliasAllowance(now.Add(2*time.Hour), 0) != 1 || w.aliasAllowance(now.Add(2*time.Hour), 1) != 0 {
		t.Fatal("retained low water must prevent cold, and repetition cannot extend local expiry")
	}
	if !rateWindowObservation(t, &w, now.Add(2*time.Hour), now.Add(3*time.Hour), 1, 5000, 4999) || w.rate.Remaining != 4999 || w.aliasAllowance(now.Add(2*time.Hour), 0) != maxAliases {
		t.Fatal("expired unanchored numerical bounds must not poison qualified new anchor", w.rate)
	}
}

func Test_observeRate_unanchoredMixedAndLowWaterSurvivePlausibleAnchor(t *testing.T) {
	now, anchor := rateWindowFixture()
	far := now.Add(24 * time.Hour)
	runRateWindowSteps(t, []rateWindowStep{
		{"first far low water", now, RateEvidence{Cost: 2, Limit: 5000, Remaining: 1201, ResetAt: far}, false, rateWindowSnapshot{1201, 5000, 2, time.Time{}, false, false, 1, 0}},
		{"far larger limit raises reserve", now, RateEvidence{Cost: 3, Limit: 6000, Remaining: 4999, ResetAt: far}, false, rateWindowSnapshot{1201, 6000, 3, time.Time{}, false, true, 0, 0}},
		{"plausible anchor keeps mixed and unaffordable reserve", now, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: anchor}, false, rateWindowSnapshot{1201, 6000, 3, anchor, false, true, 0, 0}},
		{"genuine distinct rollover", anchor, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: anchor.Add(time.Hour)}, true, rateWindowSnapshot{4999, 5000, 1, anchor.Add(time.Hour), true, false, maxAliases, maxAliases}},
	})
}

func Test_observeRate_implausibleResetPreservesExistingQualifiedWindow(t *testing.T) {
	now, anchor := rateWindowFixture()
	runRateWindowSteps(t, []rateWindowStep{
		{"qualified", now, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4000, ResetAt: anchor}, true, rateWindowSnapshot{4000, 5000, 1, anchor, true, false, maxAliases, maxAliases}},
		{"far cannot extend live qualified reset but tightens quota", now, RateEvidence{Cost: 2, Limit: 5000, Remaining: 1001, ResetAt: now.Add(24 * time.Hour)}, false, rateWindowSnapshot{1001, 5000, 2, anchor, false, false, 0, 0}},
		{"matching qualified reset does not clear actual dispute", now, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: anchor}, false, rateWindowSnapshot{1001, 5000, 2, anchor, false, false, 0, 0}},
		{"actual expiry permits new distinct anchor", anchor, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: anchor.Add(time.Hour)}, true, rateWindowSnapshot{4999, 5000, 1, anchor.Add(time.Hour), true, false, maxAliases, maxAliases}},
		{"far after actual expiry starts new bounded numeric hold", anchor.Add(time.Hour), RateEvidence{Cost: 3, Limit: 5000, Remaining: 3000, ResetAt: now.Add(25 * time.Hour)}, false, rateWindowSnapshot{3000, 5000, 3, time.Time{}, false, false, 1, 0}},
		{"later valid anchor carries new hold not expired window", anchor.Add(time.Hour), RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: anchor.Add(2 * time.Hour)}, true, rateWindowSnapshot{3000, 5000, 3, anchor.Add(2 * time.Hour), true, false, maxAliases, maxAliases}},
	})
}

func Test_observeRate_resetHorizonBoundary(t *testing.T) {
	now, _ := rateWindowFixture()
	for _, tc := range []struct {
		name      string
		delta     time.Duration
		qualified bool
	}{
		{"existing generous header bound", 2 * time.Hour, true},
		{"above existing bound", 2*time.Hour + time.Nanosecond, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var w Worker
			reset := now.Add(tc.delta)
			if got := rateWindowObservation(t, &w, now, reset, 1, 5000, 4999); got != tc.qualified {
				t.Fatal("body reset validity at same horizon as header", got, tc.qualified)
			}
		})
	}
}

func Test_Advance_implausibleFirstResetStopsCurrentTurn(t *testing.T) {
	now, _ := rateWindowFixture()
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}, {ID: int64(beta.FullDatabaseID), Name: beta.NameWithOwner}}}
	var w Worker
	calls := 0
	used, err := w.Advance(context.Background(), inv, func(_ context.Context, req BatchRequest, remaining int) (BatchPage, error) {
		calls++
		if remaining != 3-calls {
			t.Fatal("history reserve changed", remaining, calls)
		}
		data := map[string]json.RawMessage{}
		for i, alias := range req.Aliases {
			switch req.Variables[fmt.Sprintf("name%d", i)] {
			case "alpha":
				data[alias] = repoPage(t, alpha, 0, false, "")
			case "beta":
				data[alias] = repoPage(t, beta, 0, false, "")
			default:
				t.Fatal("unexpected fixture repository")
			}
		}
		return BatchPage{Body: batchBody(t, data, RateEvidence{Cost: 2, Limit: 5000, Remaining: 4999 - calls, ResetAt: now.Add(24 * time.Hour)}, nil), ActualDispatches: 1}, nil
	}, func() time.Time { return now }, time.Hour, 3, 1, nil)
	if calls != 1 || used != 1 || err != nil || w.rateTrusted {
		t.Fatal("unqualified reset must stop this turn without discarding qualified alias data", calls, used, err)
	}
	if w.Summary(inv, now, time.Hour, true).Checks.FreshRepositories != 1 {
		t.Fatal("independently qualified first alias should remain available")
	}
}
