package currentpr

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/stretchr/testify/require"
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

func TestCurrentGraphQLRepeatedOrdinaryRefusalsRotateBeforeRetry(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}, {ID: int64(beta.FullDatabaseID), Name: beta.NameWithOwner}}}
	for _, name := range []string{"oversized", "transport"} {
		t.Run(name, func(t *testing.T) {
			var w Worker
			var order []string
			read := func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
				selected := req.Variables["name0"].(string)
				order = append(order, selected)
				if selected == "alpha" {
					if name == "oversized" {
						return BatchPage{Body: make([]byte, maxBody+1), ActualDispatches: 1}, nil
					}
					return BatchPage{ActualDispatches: 1}, fmt.Errorf("ordinary transport refusal")
				}
				return BatchPage{Body: batchBody(t, map[string]json.RawMessage{"a0": repoPage(t, beta, 0, false, "")},
					RateEvidence{Cost: 1, Limit: 5000, Remaining: 4900, ResetAt: now.Add(time.Hour)}, nil), ActualDispatches: 1}, nil
			}
			clock := func() time.Time { return now }
			used, err := w.Advance(context.Background(), inv, read, clock, time.Hour, 1, 0, nil)
			if used != 1 || err == nil || len(order) != 1 || order[0] != "alpha" {
				t.Fatal("first refusal must consume only its own turn", used, err, order)
			}
			used, err = w.Advance(context.Background(), inv, read, clock, time.Hour, 1, 0, nil)
			if used != 1 || err != nil || len(order) != 2 || order[1] != "beta" {
				t.Fatal("refused alpha must not monopolize next turn", used, err, order)
			}
			qualified := w.View().Summary(inv, now, time.Hour, int64(beta.FullDatabaseID), 0, true, true)
			if !qualified.Checks.Complete || !qualified.Statuses.Complete {
				t.Fatal("other repository must acquire complete empty evidence", qualified)
			}
			used, err = w.Advance(context.Background(), inv, read, clock, time.Hour, 1, 0, nil)
			if used != 1 || err == nil || len(order) != 3 || order[2] != "alpha" {
				t.Fatal("refused task must retain later retry opportunity", used, err, order)
			}
		})
	}
}

func TestCurrentGraphQLStatusFallbackInvalidatesOnChangedInventory(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}}}
	clock := func() time.Time { return now }
	var w Worker
	read := func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
		data := map[string]json.RawMessage{"a0": repoPage(t, alpha, 1, false, "", pr(1, alpha, sha))}
		if _, head := req.Variables["sha0"]; head {
			data["a0"] = headPage(t, alpha, sha, 0, 1, false, "", status("pending", "context", "PENDING", alpha, sha))
		}
		return BatchPage{Body: batchBody(t, data, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4900, ResetAt: now.Add(time.Hour)}, nil), ActualDispatches: 1}, nil
	}
	_, err := w.Advance(context.Background(), inv, read, clock, 30*time.Minute, 10, 0, nil)
	if err != nil || !w.Summary(inv, now, 30*time.Minute, true).Statuses.Complete {
		t.Fatal("initial status sample", err)
	}
	w.ResetOwnership()
	fallback := w.Summary(inv, now, 30*time.Minute, true)
	if fallback.Checks.Complete || !fallback.Statuses.Complete || fallback.Statuses.Pending != 1 {
		t.Fatal("status-only fallback", fallback)
	}
	if fallback.Statuses.Oldest == nil || !fallback.Statuses.Oldest.Equal(now) {
		t.Fatal("fallback must preserve original sample age", fallback)
	}
	fresh := w.Summary(inv, now.Add(30*time.Minute-time.Second), 30*time.Minute, true)
	expired := w.Summary(inv, now.Add(30*time.Minute), 30*time.Minute, true)
	if !fresh.Statuses.Complete || expired.Statuses.Complete || expired.Statuses.Pending != 0 {
		t.Fatal("fallback must expire at original TTL, without refresh", fresh, expired)
	}
	now = now.Add(time.Minute)
	_, err = w.Advance(context.Background(), inv, func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
		if _, head := req.Variables["sha0"]; head {
			t.Fatal("only new inventory may fit this turn")
		}
		return BatchPage{Body: batchBody(t, map[string]json.RawMessage{"a0": repoPage(t, alpha, 1, false, "", pr(1, alpha, otherSHA))},
			RateEvidence{Cost: 1, Limit: 5000, Remaining: 4899, ResetAt: now.Add(time.Hour)}, nil), ActualDispatches: 1}, nil
	}, clock, 30*time.Minute, 1, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	changed := w.Summary(inv, now, 30*time.Minute, true)
	if changed.Statuses.Complete || changed.Statuses.Pending != 0 {
		t.Fatal("newly proven changed HEAD must invalidate old status before reacquisition", changed)
	}
}

func TestCurrentGraphQLStatusFallbackInvalidatesOnContradictoryHeadPage(t *testing.T) {
	for _, tc := range []struct {
		name, prior, next string
		bad               bool
		changed           bool
	}{
		{"new pending", "", "PENDING", false, true},
		{"pending terminal", "PENDING", "SUCCESS", false, true},
		{"removed", "PENDING", "", false, true},
		{"malformed", "PENDING", "PENDING", true, true},
		{"unchanged", "PENDING", "PENDING", false, false},
		{"count before status rows", "", "PENDING", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
			clock := func() time.Time { return now }
			inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}}}
			var w Worker
			updated := false
			read := func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
				data := map[string]json.RawMessage{}
				for i, alias := range req.Aliases {
					head, ok := req.Variables[fmt.Sprint("sha", i)]
					if !ok {
						data[alias] = repoPage(t, alpha, 2, false, "", pr(1, alpha, sha), pr(2, alpha, otherSHA))
						continue
					}
					value := head.(string)
					if updated && value != sha {
						t.Fatal("second HEAD must remain unfinished at contradictory page")
					}
					state := ""
					if value == sha {
						state = tc.prior
						if updated {
							state = tc.next
						}
					}
					if updated && tc.bad {
						data[alias] = headPage(t, beta, value, 0, 0, false, "")
					} else if updated && tc.name == "count before status rows" {
						data[alias] = headPage(t, alpha, value, 1, 1, true, "next-context", check("CR_observed", "IN_PROGRESS", alpha, value, "provider", 8))
					} else if state != "" {
						data[alias] = headPage(t, alpha, value, 0, 1, false, "", status("pending", "context", state, alpha, value))
					} else {
						data[alias] = headPage(t, alpha, value, 0, 0, false, "")
					}
				}
				remaining := 4900
				if updated {
					remaining = 1001 // only one alias permitted in the next request
				}
				return BatchPage{Body: batchBody(t, data, RateEvidence{Cost: 1, Limit: 5000, Remaining: remaining, ResetAt: now.Add(time.Hour)}, nil), ActualDispatches: 1}, nil
			}
			_, err := w.Advance(context.Background(), inv, read, clock, 30*time.Minute, 10, 0, nil)
			if err != nil || !w.Summary(inv, now, 30*time.Minute, true).Statuses.Complete {
				t.Fatal("initial complete two-HEAD status sample", err)
			}
			w.ResetOwnership()
			updated = true
			// Separate bounded inventory and first HEAD turns. Positive
			// contradictory evidence must invalidate immediately even though
			// the second HEAD/next page is not finalized.
			_, err = w.Advance(context.Background(), inv, read, clock, 30*time.Minute, 1, 0, nil)
			if err != nil || !w.Summary(inv, now, 30*time.Minute, true).Statuses.Complete {
				t.Fatal("unchanged inventory should retain prior evidence", err)
			}
			_, err = w.Advance(context.Background(), inv, read, clock, 30*time.Minute, 1, 0, nil)
			if err != nil || w.pending[int64(alpha.FullDatabaseID)] == nil || w.pending[int64(alpha.FullDatabaseID)].completeWork() {
				t.Fatal("first HEAD response must leave pending generation", err)
			}
			got := w.Summary(inv, now, 30*time.Minute, true)
			if tc.changed {
				if got.Statuses.Complete || got.Statuses.Pending != 0 || got.Statuses.Terminal != 0 {
					t.Fatal("contradictory status source must invalidate old qualified count", got)
				}
			} else if !got.Statuses.Complete || got.Statuses.Pending != 1 || got.Statuses.Oldest == nil || !got.Statuses.Oldest.Equal(now) {
				t.Fatal("unchanged partial refresh should retain prior age/count", got)
			}
		})
	}
}

func TestCurrentGraphQLStatusFallbackConflictingOpaqueRepositoryIdentity(t *testing.T) {
	var old, current Inventory
	old.Want = Repo{FullDatabaseID: alpha.FullDatabaseID, NameWithOwner: alpha.NameWithOwner}
	current.Want = old.Want
	changed := alpha
	changed.ID = "R_different_opaque_identity"
	if err := old.add(repoPage(t, alpha, 1, false, "", pr(1, alpha, sha)), ""); err != nil {
		t.Fatal(err)
	}
	changedPull := pr(1, changed, sha)
	changedPull["baseRepository"] = identity(changed)
	if err := current.add(repoPage(t, changed, 1, false, "", changedPull), ""); err != nil {
		t.Fatal(err)
	}
	if !old.complete() || !current.complete() || !conflictsWithInventory(old, current) || conflictsWithInventory(old, old) {
		t.Fatal("same numeric identity with contradictory opaque repo must invalidate fallback")
	}
}

// A check label is presentation metadata, not the check's identity or
// lifecycle. Keep the sampled row intact and provide an explicit preview
// label when the provider supplies no displayable name.
func TestCurrentCheckPreviewNameUnavailable(t *testing.T) {
	const unavailable = "Check name unavailable"
	const named = " actual Name "
	bounded := strings.Repeat("한", 256)
	for _, tc := range []struct {
		name           string
		supplied       bool
		input          any
		sampled, label string
	}{
		{name: "absent", label: unavailable},
		{name: "null", supplied: true, label: unavailable},
		{name: "empty", supplied: true, input: "", label: unavailable},
		{name: "whitespace", supplied: true, input: " \t", sampled: " \t", label: unavailable},
		{name: "named", supplied: true, input: named, sampled: named, label: named},
		{name: "bounded", supplied: true, input: bounded + "한", sampled: bounded, label: bounded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := check("CR_opaque", "IN_PROGRESS", alpha, sha, "provider", 8)
			if tc.supplied {
				row["name"] = tc.input
			}
			h := Head{Want: alpha, SHA: sha}
			require.NoError(t, h.add(headPage(t, alpha, sha, 1, 0, false, "", row), "", nil))
			require.True(t, h.complete(false))
			require.Len(t, h.Rows, 1)
			require.Equal(t, tc.sampled, h.Rows[0].Name, "sample must preserve exact bounded provider metadata")
			before := h.Rows[0]

			g := generation{inventory: Inventory{Heads: map[string][]int{sha: {7}}}}
			var summary Summary
			repo := database.CurrentPRRepository{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}
			require.True(t, summary.appendCheckSummary(repo, sha, &g, &h, 8, true, true, map[int64]string{}))
			require.Equal(t, Coverage{Running: 1, FreshHeads: 1}, summary.Checks)
			require.Equal(t, []CheckPreview{{
				RepositoryID: repo.ID,
				Repository:   repo.Name,
				HeadSHA:      sha,
				PRNumbers:    []int{7},
				NodeID:       "CR_opaque",
				Name:         tc.label,
				AppID:        8,
				Provider:     "display provider",
				Status:       "IN_PROGRESS",
			}}, summary.Active, "exact preview identity and label")
			require.Equal(t, before, h.Rows[0], "presentation must not mutate evidence")
		})
	}
}

func TestCurrentCheckPreviewRejectsMalformedName(t *testing.T) {
	row := check("CR_opaque", "IN_PROGRESS", alpha, sha, "provider", 8)
	row["name"] = 1
	h := Head{Want: alpha, SHA: sha}
	require.Error(t, h.add(headPage(t, alpha, sha, 1, 0, false, "", row), "", nil))
	require.False(t, h.complete(false), "malformed name type must not qualify")
}

func TestCurrentGraphQLMissingRemainingDoesNotInventExhaustion(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{
		{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner},
		{ID: int64(beta.FullDatabaseID), Name: beta.NameWithOwner},
	}}
	for _, name := range []string{"absent", "null", "explicit zero"} {
		t.Run(name, func(t *testing.T) {
			var w Worker
			calls := 0
			clock := func() time.Time { return now }
			read := func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
				calls++
				require.Len(t, req.Aliases, 1, "cold or last unqualified rate evidence cannot expand aliases")
				repo := alpha
				if calls > 1 {
					repo = beta
				}
				require.Equal(t, strings.Split(repo.NameWithOwner, "/")[1], req.Variables["name0"])
				data := map[string]json.RawMessage{req.Aliases[0]: repoPage(t, repo, 0, false, "")}
				rate := map[string]any{"cost": 1, "limit": 5000, "remaining": 4900, "resetAt": now.Add(time.Hour)}
				if calls == 1 {
					switch name {
					case "absent":
						delete(rate, "remaining")
					case "null":
						rate["remaining"] = nil
					case "explicit zero":
						rate["remaining"] = 0
					}
				}
				data["rateLimit"] = raw(t, rate)
				return BatchPage{Body: raw(t, map[string]any{"data": data}), ActualDispatches: 1}, nil
			}
			used, err := w.Advance(context.Background(), inv, read, clock, time.Hour, 10, 2, nil)
			require.NoError(t, err)
			require.Equal(t, 1, used)
			require.Equal(t, 1, calls)
			require.False(t, w.Summary(inv, now, time.Hour, true).Checks.Complete)

			used, err = w.Advance(context.Background(), inv, read, clock, time.Hour, 10, 2, nil)
			require.NoError(t, err)
			if name == "explicit zero" {
				require.Zero(t, used, "actual exhausted quota cannot dispatch")
				require.Equal(t, 1, calls)
				return
			}
			require.Equal(t, 1, used, "missing remaining permits the next bounded cold query")
			require.Equal(t, 2, calls)
			require.True(t, w.Summary(inv, now, time.Hour, true).Checks.Complete)
		})
	}
}

func TestCurrentGraphQLIncompleteRatePreservesPriorQuota(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	reset := now.Add(time.Hour)
	for _, remaining := range []int{0, 4900} {
		for _, field := range []string{"cost", "limit", "remaining", "resetAt"} {
			for _, missing := range []bool{true, false} {
				t.Run(fmt.Sprintf("remaining_%d_%s_missing_%t", remaining, field, missing), func(t *testing.T) {
					var w Worker
					old := RateEvidence{Cost: 2, Limit: 5000, Remaining: remaining, ResetAt: reset}
					_ = w.observeRate(batchBody(t, map[string]json.RawMessage{}, old, nil), now)
					rate := map[string]any{"cost": 1, "limit": 5000, "remaining": 4999, "resetAt": reset}
					if missing {
						delete(rate, field)
					} else {
						rate[field] = nil
					}
					require.False(t, w.observeRate(raw(t, map[string]any{"data": map[string]any{"rateLimit": rate}}), now))
					require.Equal(t, old, w.rate, "unusable evidence must not replace known quota")
					require.False(t, w.rateTrusted)
					require.Equal(t, 2, w.rateCostCeiling)
					want := 1
					if remaining == 0 {
						want = 0
					}
					require.Equal(t, want, w.aliasAllowance(now, 0))
					require.Zero(t, w.aliasAllowance(now, 1))
				})
			}
		}
	}
}
