package currentpr

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
)

func batchBody(t *testing.T, data map[string]json.RawMessage, points RateEvidence, errors []map[string]any) []byte {
	data["rateLimit"] = raw(t, points)
	return raw(t, map[string]any{"data": data, "errors": errors})
}
func TestCurrentGraphQLWorkerActualLogicalCapacityAndCoverage(t *testing.T) {
	for _, heads := range []int{10, 20, 36} {
		t.Run(fmt.Sprint(heads), func(t *testing.T) {
			now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
			inv := database.CurrentPRRepositoryInventory{}
			for i := 1; i <= 19; i++ {
				inv.Repositories = append(inv.Repositories, database.CurrentPRRepository{ID: int64(i) + 4_000_000_000, Name: fmt.Sprintf("owner/repo-%d", i), CheckRevision: int64(290 + i)})
			}
			var w Worker
			calls, headRows, repoRows := 0, 0, 0
			read := func(_ context.Context, req BatchRequest, remaining int) (BatchPage, error) {
				if remaining < 1 || len(req.Aliases) > 5 || !strings.HasPrefix(req.Query, "query ") || strings.Contains(req.Query, "mutation") || strings.Contains(req.Query, "owner/repo-") {
					t.Fatal("invalid read-only batch", req.Query)
				}
				calls++
				data := map[string]json.RawMessage{}
				for i, alias := range req.Aliases {
					suffix := fmt.Sprint(i)
					name := req.Variables["name"+suffix].(string)
					owner := req.Variables["owner"+suffix]
					if owner != "owner" || req.Variables["after"+suffix] != nil {
						t.Fatal("unexpected query scope")
					}
					var n int
					_, e := fmt.Sscanf(name, "repo-%d", &n)
					if e != nil || n < 1 || n > 19 {
						t.Fatal(name)
					}
					repo := Repo{ID: fmt.Sprintf("R_demo_%d", n), FullDatabaseID: BigID(int64(n) + 4_000_000_000), NameWithOwner: "owner/" + name}
					if shaRaw, ok := req.Variables["sha"+suffix]; ok {
						oid := shaRaw.(string)
						headRows++
						data[alias] = headPage(t, repo, oid, 2, 1, false, "", check("CR_"+oid, "IN_PROGRESS", repo, oid, "arbitrary", 9), check("CR_native_"+oid, "PENDING", repo, oid, "github-actions", 99), status("SC_"+oid, "another", "SUCCESS", repo, oid))
					} else {
						rows := []any{}
						for j := n; j <= heads; j += 19 {
							rows = append(rows, map[string]any{"number": j, "state": "OPEN", "baseRepository": identity(repo), "headRepository": identity(repo), "headRefOid": fmt.Sprintf("%040x", j)})
						}
						repoRows++
						data[alias] = repoPage(t, repo, len(rows), false, "", rows...)
					}
				}
				return BatchPage{Body: batchBody(t, data, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4900 - calls, ResetAt: now.Add(time.Hour)}, nil), ActualDispatches: 1}, nil
			}
			receipts := map[string]AppReceipt{"A_github-actions": {ID: "A_github-actions", Slug: "github-actions", Owner: "github", NumericID: 99}}
			used, e := w.Advance(context.Background(), inv, read, func() time.Time { return now }, 30*time.Minute, 40, 2, receipts)
			if e != nil {
				t.Fatal(e)
			}
			s := w.Summary(inv, now, 30*time.Minute, true)
			if !s.Checks.Complete || !s.Statuses.Complete || s.Checks.Running != heads || s.Checks.Pending != 0 || s.Statuses.Terminal != heads || s.Checks.FreshRepositories != 19 || repoRows != 19 || headRows != heads || used != calls || used > 38 {
				t.Fatal("wrong bounded projection", s, used, calls, repoRows, headRows)
			}
			t.Logf("19 repo / %d current HEAD: %d actual injected page dispatches, cold 1-alias then <=5, complete external running %d, distinct statuses %d", heads, used, s.Checks.Running, s.Statuses.Terminal)
			// Exact new revision makes one repository unknown before refreshed.
			inv.Repositories[0].CheckRevision++
			s = w.Summary(inv, now, 30*time.Minute, true)
			if s.Checks.Complete || s.Checks.UnknownRepositories != 1 {
				t.Fatal("revision invalidation", s)
			}
			// Scope expansion enters as unknown, not a silent fresh zero.
			inv.UnboundNames = []string{"owner/configured-only"}
			s = w.Summary(inv, now, 30*time.Minute, true)
			if s.Checks.UnknownRepositories != 2 {
				t.Fatal("unbound scope", s)
			}
			now = now.Add(30 * time.Minute)
			s = w.Summary(inv, now, 30*time.Minute, true)
			if s.Checks.Complete || s.Checks.Running != 0 {
				t.Fatal("freshness not original start", s)
			}
		})
	}
}
func TestCurrentGraphQLWorkerPartialAliasAndSharedBudget(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}, {ID: int64(beta.FullDatabaseID), Name: beta.NameWithOwner}}}
	clock := func() time.Time { return now }
	var w Worker
	calls := 0
	read := func(_ context.Context, req BatchRequest, remaining int) (BatchPage, error) {
		calls++
		if remaining < 2 {
			t.Fatal("shared actual dispatch reserve exhausted")
		}
		data := map[string]json.RawMessage{}
		for i, alias := range req.Aliases {
			name := req.Variables["name"+fmt.Sprint(i)]
			repo := alpha
			if name == "beta" {
				repo = beta
			}
			if repo == alpha {
				data[alias] = repoPage(t, repo, 0, false, "")
			} else {
				data[alias] = raw(t, nil)
			}
		}
		return BatchPage{Body: batchBody(t, data, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: now.Add(time.Hour)}, nil), ActualDispatches: 2}, nil
	}
	n, e := w.Advance(context.Background(), inv, read, clock, time.Hour, 4, 2, nil)
	if e != nil || n != 2 || calls != 1 {
		t.Fatal("actual redirect accounting", n, calls, e)
	}
	got := w.Summary(inv, now, time.Hour, true)
	if got.Checks.Complete || got.Checks.FreshRepositories != 1 || got.Checks.UnknownRepositories != 1 {
		t.Fatal("partial coverage", got)
	}
	n, e = w.Advance(context.Background(), inv, read, clock, time.Hour, 4, 2, nil)
	if e != nil || n != 2 || calls != 2 {
		t.Fatal(e, n, calls)
	}
	got = w.Summary(inv, now, time.Hour, true)
	if got.Checks.Complete || got.Checks.FreshRepositories != 1 || got.Checks.UnknownRepositories != 1 || got.Checks.Running != 0 {
		t.Fatal("null alias falsely zero-qualified", got)
	}
}
func TestCurrentGraphQLWorkerUnknownAndLowPointsStop(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}, {ID: int64(beta.FullDatabaseID), Name: beta.NameWithOwner}}}
	clock := func() time.Time { return now }
	for _, name := range []string{"low-points", "missing-rate", "secondary-limit"} {
		t.Run(name, func(t *testing.T) {
			var w Worker
			calls := 0
			read := func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
				calls++
				data := map[string]json.RawMessage{req.Aliases[0]: repoPage(t, alpha, 0, false, "")}
				var body []byte
				switch name {
				case "low-points":
					body = batchBody(t, data, RateEvidence{Cost: 1, Limit: 5000, Remaining: 1000, ResetAt: now.Add(time.Hour)}, nil)
				case "missing-rate":
					body = raw(t, map[string]any{"data": data})
				case "secondary-limit":
					body = batchBody(t, data, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: now.Add(time.Hour)}, []map[string]any{{"type": "RATE_LIMITED", "path": []string{req.Aliases[0]}}})
				}
				return BatchPage{Body: body, ActualDispatches: 1}, nil
			}
			n, e := w.Advance(context.Background(), inv, read, clock, time.Hour, 40, 2, nil)
			if n != 1 || calls != 1 {
				t.Fatal("rate evidence did not stop", n, calls, e)
			}
			if name == "secondary-limit" && e != ErrSharedBackoff {
				t.Fatal(e)
			}
			if name == "low-points" {
				n, e = w.Advance(context.Background(), inv, read, clock, time.Hour, 40, 2, nil)
				if e != nil || n != 0 || calls != 1 {
					t.Fatal("low reserve should guard subsequent turn")
				}
			}
			if w.Summary(inv, now, time.Hour, true).Checks.Complete {
				t.Fatal("unknown scope qualified")
			}
		})
	}
}

func TestCurrentGraphQLWorkerRateSameWindowCannotExpand(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	var w Worker
	blob := func(cost, limit, remaining int, reset time.Time) []byte {
		return batchBody(t, map[string]json.RawMessage{}, RateEvidence{Cost: cost, Limit: limit, Remaining: remaining, ResetAt: reset}, nil)
	}
	reset := now.Add(time.Hour)
	if !w.observeRate(blob(2, 5000, 1003, reset), now) {
		t.Fatal("initial")
	}
	if !w.observeRate(blob(1, 5000, 4999, reset), now) || w.rate.Remaining != 1003 || w.rateCostCeiling != 2 {
		t.Fatal("same-window increases are unsafe", w.rate)
	}
	if w.observeRate(blob(1, 6000, 4999, reset), now) || !w.mixedRate || w.rate.Remaining != 1003 || w.rate.Limit != 6000 {
		t.Fatal("mixed limit reserve", w.rate)
	}
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}}}
	n, e := w.Advance(context.Background(), inv, func(context.Context, BatchRequest, int) (BatchPage, error) {
		t.Fatal("reserve must stop before any dispatch")
		return BatchPage{}, nil
	}, func() time.Time { return now }, time.Hour, 40, 2, nil)
	if e != nil || n != 0 {
		t.Fatal(e, n)
	}
}

func TestCurrentGraphQLWorkerRateLimitWithoutDataSharedStop(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}}}
	for _, body := range []string{
		`{"data":null,"errors":[{"type":"RATE_LIMITED"}]}`,
		`{"errors":[{"type":"ABUSE_DETECTED"}]}`,
		`{"data":null,"errors":[{"type":"RATE_LIMITED","path":["a0","pullRequests"]}]}`,
	} {
		var w Worker
		n, e := w.Advance(context.Background(), inv, func(_ context.Context, _ BatchRequest, _ int) (BatchPage, error) {
			return BatchPage{Body: []byte(body), ActualDispatches: 1}, nil
		}, func() time.Time { return now }, time.Hour, 40, 2, nil)
		if n != 1 || e != ErrSharedBackoff || w.Summary(inv, now, time.Hour, true).Checks.Complete {
			t.Fatal("missing data must preserve shared stop", n, e)
		}
	}
	for _, body := range []string{`{"data":null,"errors":[{"type":"FORBIDDEN"}]}`, `{"data":null}`, `{"errors":`} {
		if _, e := qualifiedAliases([]byte(body), []string{"a0"}); e == nil || e == ErrSharedBackoff {
			t.Fatal("ordinary malformed/denied is not synthetic rate status", e)
		}
	}
}

func TestCurrentGraphQLWorkerInvalidAccountingConsumesWholeTurn(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}}}
	for _, reported := range []int{-1, 0, 9, 1000} {
		var w Worker
		n, e := w.Advance(context.Background(), inv, func(_ context.Context, _ BatchRequest, remaining int) (BatchPage, error) {
			if remaining != 8 {
				t.Fatal(remaining)
			}
			return BatchPage{Body: raw(t, map[string]any{}), ActualDispatches: reported}, nil
		}, func() time.Time { return now }, time.Hour, 10, 2, nil)
		// Compare error text so the test-only old candidate builds too.
		if n != 10 || e == nil || !strings.Contains(e.Error(), "whole shared turn unavailable") || w.Summary(inv, now, time.Hour, true).Checks.Complete {
			t.Fatal("invalid accounting must burn entire shared turn", reported, n, e)
		}
	}
}

func TestCurrentGraphQLWorkerUnusableResponseRevokesExpansion(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}, {ID: int64(beta.FullDatabaseID), Name: beta.NameWithOwner}}}
	for _, name := range []string{"oversize", "impossible-count", "zero-count"} {
		t.Run(name, func(t *testing.T) {
			var w Worker
			w.observeRate(batchBody(t, map[string]json.RawMessage{}, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4900, ResetAt: now.Add(time.Hour)}, nil), now)
			_, e := w.Advance(context.Background(), inv, func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
				if len(req.Aliases) != 2 {
					t.Fatal("known evidence did not expand")
				}
				switch name {
				case "oversize":
					return BatchPage{Body: make([]byte, maxBody+1), ActualDispatches: 1}, nil
				case "zero-count":
					return BatchPage{}, nil
				default:
					return BatchPage{ActualDispatches: 99}, nil
				}
			}, func() time.Time { return now }, time.Hour, 10, 2, nil)
			if e == nil {
				t.Fatal("invalid reader result accepted")
			}
			_, e = w.Advance(context.Background(), inv, func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
				if len(req.Aliases) != 1 {
					t.Fatal("missing evidence must force single alias", len(req.Aliases))
				}
				return BatchPage{}, ErrSharedBackoff
			}, func() time.Time { return now }, time.Hour, 10, 2, nil)
			if e != ErrSharedBackoff {
				t.Fatal(e)
			}
		})
	}
}
