package currentpr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
)

func TestCurrentGraphQLMissingRateCannotQualifySingleRepository(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}}}
	for _, name := range []string{"absent", "null", "valid exhausted reserve", "global rate limit"} {
		t.Run(name, func(t *testing.T) {
			var w Worker
			calls := 0
			used, err := w.Advance(context.Background(), inv, func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
				calls++
				data := map[string]json.RawMessage{req.Aliases[0]: repoPage(t, alpha, 0, false, "")}
				body := raw(t, map[string]any{"data": data})
				switch name {
				case "null":
					data["rateLimit"] = raw(t, nil)
					body = raw(t, map[string]any{"data": data})
				case "valid exhausted reserve":
					body = batchBody(t, data, RateEvidence{Cost: 1, Limit: 5000, Remaining: 1000, ResetAt: now.Add(time.Hour)}, nil)
				case "global rate limit":
					body = []byte(`{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`)
				}
				return BatchPage{Body: body, ActualDispatches: 1}, nil
			}, func() time.Time { return now }, 30*time.Minute, 10, 0, nil)
			if used != 1 || calls != 1 {
				t.Fatal("must stop at actual dispatch", used, calls)
			}
			s := w.Summary(inv, now, 30*time.Minute, true)
			if name == "valid exhausted reserve" {
				if err != nil || !s.Checks.Complete || !s.Statuses.Complete || s.Checks.FreshRepositories != 1 {
					t.Fatal("valid complete empty alias despite no further dispatch allowance", err, s)
				}
				return
			}
			wantErr := unverified
			if name == "global rate limit" {
				wantErr = ErrSharedBackoff
			}
			if !errors.Is(err, wantErr) || s.Checks.Complete || s.Statuses.Complete || s.Checks.UnknownRepositories != 1 || s.Statuses.UnknownRepositories != 1 {
				t.Fatal("missing or refused rate evidence must not qualify even one empty repository", err, s)
			}
		})
	}
}

type refreshStates struct {
	check, status string
}

func refreshRows(r Repo, head string, states refreshStates) []any {
	var rows []any
	if states.check != "" {
		rows = append(rows, check("CR_refresh", states.check, r, head, "external", 8))
	}
	if states.status != "" {
		rows = append(rows, status("SC_refresh", "context", states.status, r, head))
	}
	return rows
}

func refreshStateCount(state string) int {
	if state != "" {
		return 1
	}
	return 0
}

type proactiveRefreshFixture struct {
	w       Worker
	inv     database.CurrentPRRepositoryInventory
	now     time.Time
	reset   time.Time
	prior   refreshStates
	oldView *View
	started time.Time
}

func newProactiveRefreshFixture(t *testing.T, prior refreshStates) *proactiveRefreshFixture {
	t.Helper()
	f := &proactiveRefreshFixture{
		inv:   database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}}},
		now:   time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		prior: prior,
	}
	f.started, f.reset = f.now, f.now.Add(time.Hour)
	used, err := f.w.Advance(context.Background(), f.inv, func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
		data := map[string]json.RawMessage{}
		for i, alias := range req.Aliases {
			value, head := req.Variables[fmt.Sprintf("sha%d", i)]
			if !head {
				data[alias] = repoPage(t, alpha, 2, false, "", pr(1, alpha, sha), pr(2, alpha, otherSHA))
				continue
			}
			oid := value.(string)
			states := refreshStates{}
			if oid == sha {
				states = prior
			}
			data[alias] = headPage(t, alpha, oid, refreshStateCount(states.check), refreshStateCount(states.status), false, "", refreshRows(alpha, oid, states)...)
		}
		return f.page(t, data, 4900), nil
	}, func() time.Time { return f.now }, 30*time.Minute, 10, 0, nil)
	s := f.w.Summary(f.inv, f.now, 30*time.Minute, true)
	if err != nil || used != 2 || !s.Checks.Complete || !s.Statuses.Complete {
		t.Fatal("initial two-HEAD qualified sample", err, used, s)
	}
	f.oldView = f.w.View()
	f.now = f.now.Add(15 * time.Minute) // proactive refresh, prior age remains fresh.
	return f
}

func (f *proactiveRefreshFixture) page(t *testing.T, data map[string]json.RawMessage, remaining int) BatchPage {
	t.Helper()
	return BatchPage{Body: batchBody(t, data, RateEvidence{Cost: 1, Limit: 5000, Remaining: remaining, ResetAt: f.reset}, nil), ActualDispatches: 1}
}

func (f *proactiveRefreshFixture) onePage(t *testing.T, body json.RawMessage, expectHead bool) {
	t.Helper()
	used, err := f.w.Advance(context.Background(), f.inv, func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
		_, head := req.Variables["sha0"]
		if head != expectHead || len(req.Aliases) != 1 || (head && req.Variables["sha0"] != sha) {
			t.Fatal("one exact refresh page expected", req.Variables)
		}
		return f.page(t, map[string]json.RawMessage{req.Aliases[0]: body}, 1001), nil
	}, func() time.Time { return f.now }, 30*time.Minute, 1, 0, nil)
	if err != nil || used != 1 {
		t.Fatal("one exact delegated refresh", err, used)
	}
}

func (f *proactiveRefreshFixture) assertCoverage(t *testing.T, checks, statuses bool) {
	t.Helper()
	got := f.w.Summary(f.inv, f.now, 30*time.Minute, true)
	if got.Checks.Complete != checks || got.Statuses.Complete != statuses {
		t.Fatal("qualified prior sample must reflect new contradiction", got)
	}
	for _, lane := range []Coverage{got.Checks, got.Statuses} {
		if !lane.Complete {
			if lane.UnknownRepositories != 1 || lane.FreshRepositories != 0 || lane.Running != 0 || lane.Pending != 0 || lane.Terminal != 0 {
				t.Fatal("invalidated lane retained misleading count", lane)
			}
		} else if lane.Oldest == nil || !lane.Oldest.Equal(f.started) {
			t.Fatal("unchanged lane must preserve original age", lane)
		}
	}
	old := f.oldView.Summary(f.inv, f.now, 30*time.Minute, 0, 0, true, true)
	if !old.Checks.Complete || !old.Statuses.Complete {
		t.Fatal("published historical view was mutated", old)
	}
}

func TestCurrentGraphQLProactiveInventoryContradictionsInvalidateFinalizedScope(t *testing.T) {
	for _, tc := range []struct {
		name string
		page func(*testing.T) json.RawMessage
		keep bool
	}{
		{"new HEAD association", func(t *testing.T) json.RawMessage {
			return repoPage(t, alpha, 2, false, "", pr(1, alpha, strings.Repeat("3", 40)), pr(2, alpha, otherSHA))
		}, false},
		{"changed total before unseen association", func(t *testing.T) json.RawMessage { return repoPage(t, alpha, 3, true, "next", pr(1, alpha, sha)) }, false},
		{"removed association", func(t *testing.T) json.RawMessage { return repoPage(t, alpha, 1, false, "", pr(1, alpha, sha)) }, false},
		{"unchanged incomplete prefix", func(t *testing.T) json.RawMessage { return repoPage(t, alpha, 2, true, "next", pr(1, alpha, sha)) }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newProactiveRefreshFixture(t, refreshStates{})
			f.onePage(t, tc.page(t), false)
			if f.w.pending[int64(alpha.FullDatabaseID)] == nil {
				t.Fatal("refresh must not be finalized yet")
			}
			f.assertCoverage(t, tc.keep, tc.keep)
		})
	}
}

func TestCurrentGraphQLProactiveHeadContradictionsInvalidateOnlyAffectedLanes(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		prior, next           refreshStates
		partial               string
		keepCheck, keepStatus bool
	}{
		{"new check", refreshStates{"", "PENDING"}, refreshStates{"IN_PROGRESS", "PENDING"}, "", false, true},
		{"check lifecycle change", refreshStates{"QUEUED", "PENDING"}, refreshStates{"IN_PROGRESS", "PENDING"}, "", false, true},
		{"removed check", refreshStates{"QUEUED", "PENDING"}, refreshStates{"", "PENDING"}, "", false, true},
		{"status state change", refreshStates{"QUEUED", "PENDING"}, refreshStates{"QUEUED", "SUCCESS"}, "", true, false},
		{"status count on check-only first page", refreshStates{"QUEUED", ""}, refreshStates{"QUEUED", "PENDING"}, "check", true, false},
		{"check count on status-only first page", refreshStates{"", "PENDING"}, refreshStates{"QUEUED", "PENDING"}, "status", false, true},
		{"both populations changed", refreshStates{"", ""}, refreshStates{"QUEUED", "PENDING"}, "", false, false},
		{"unchanged complete HEAD", refreshStates{"QUEUED", "PENDING"}, refreshStates{"QUEUED", "PENDING"}, "", true, true},
		{"unchanged partial HEAD", refreshStates{"QUEUED", "PENDING"}, refreshStates{"QUEUED", "PENDING"}, "check", true, true},
		{"malformed HEAD", refreshStates{"QUEUED", "PENDING"}, refreshStates{"QUEUED", "PENDING"}, "invalid", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newProactiveRefreshFixture(t, tc.prior)
			f.onePage(t, repoPage(t, alpha, 2, false, "", pr(1, alpha, sha), pr(2, alpha, otherSHA)), false)
			f.assertCoverage(t, true, true)
			// Select the observed first-page population by its semantics,
			// rather than depending on positional row construction.
			observed := tc.next
			partial := tc.partial == "check" || tc.partial == "status"
			cursor := ""
			if partial {
				cursor = "remaining"
			}
			switch tc.partial {
			case "check":
				observed.status = ""
			case "status":
				observed.check = ""
			}
			rows := refreshRows(alpha, sha, observed)
			repo := alpha
			if tc.partial == "invalid" {
				repo = beta
			}
			f.onePage(t, headPage(t, repo, sha, refreshStateCount(tc.next.check), refreshStateCount(tc.next.status), partial, cursor, rows...), true)
			if g := f.w.pending[int64(alpha.FullDatabaseID)]; g == nil || g.completeWork() {
				t.Fatal("other HEAD or page must remain unfinished")
			}
			f.assertCoverage(t, tc.keepCheck, tc.keepStatus)
		})
	}
}

func TestCurrentGraphQLProactiveWholeRequestRefusalRetainsOriginalSample(t *testing.T) {
	f := newProactiveRefreshFixture(t, refreshStates{"QUEUED", "PENDING"})
	used, err := f.w.Advance(context.Background(), f.inv, func(context.Context, BatchRequest, int) (BatchPage, error) {
		return BatchPage{ActualDispatches: 1}, fmt.Errorf("no source observation")
	}, func() time.Time { return f.now }, 30*time.Minute, 1, 0, nil)
	if used != 1 || err == nil {
		t.Fatal("expected one dispatched refusal", used, err)
	}
	f.assertCoverage(t, true, true)
}
