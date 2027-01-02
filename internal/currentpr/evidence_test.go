package currentpr

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

const sha = "1111111111111111111111111111111111111111"
const otherSHA = "2222222222222222222222222222222222222222"

var alpha = Repo{ID: "R_opaque_alpha", FullDatabaseID: 4123456789, NameWithOwner: "owner/alpha"}
var beta = Repo{ID: "R_opaque_beta", FullDatabaseID: 5123456789, NameWithOwner: "owner/beta"}

func raw(t *testing.T, v any) []byte {
	t.Helper()
	b, e := json.Marshal(v)
	if e != nil {
		t.Fatal(e)
	}
	return b
}
func identity(r Repo) map[string]any {
	return map[string]any{"id": r.ID, "fullDatabaseId": fmt.Sprint(r.FullDatabaseID), "nameWithOwner": r.NameWithOwner}
}
func page(total int, next bool, cursor string, nodes []any) map[string]any {
	return map[string]any{"totalCount": total, "pageInfo": map[string]any{"hasNextPage": next, "endCursor": cursor}, "nodes": nodes}
}
func pr(number int, headRepo Repo, oid string) map[string]any {
	return map[string]any{"number": number, "state": "OPEN", "baseRepository": identity(alpha), "headRepository": identity(headRepo), "headRefOid": oid}
}
func repoPage(t *testing.T, r Repo, total int, next bool, cursor string, nodes ...any) []byte {
	if nodes == nil {
		nodes = []any{}
	}
	res := identity(r)
	res["pullRequests"] = page(total, next, cursor, nodes)
	return raw(t, res)
}
func commit(r Repo, oid string) map[string]any {
	return map[string]any{"oid": oid, "repository": identity(r)}
}
func check(id, state string, r Repo, oid, slug string, dbid int64) map[string]any {
	return map[string]any{"__typename": "CheckRun", "id": id, "status": state, "repository": identity(r), "checkSuite": map[string]any{"repository": identity(r), "commit": commit(r, oid), "app": map[string]any{"id": "A_" + slug, "slug": slug, "databaseId": dbid, "name": "display " + slug}}}
}
func status(id, context, state string, r Repo, oid string) map[string]any {
	return map[string]any{"__typename": "StatusContext", "id": id, "context": context, "state": state, "commit": commit(r, oid)}
}
func headPage(t *testing.T, r Repo, oid string, checkCount, statusCount int, next bool, cursor string, nodes ...any) []byte {
	if nodes == nil {
		nodes = []any{}
	}
	ctx := page(checkCount+statusCount, next, cursor, nodes)
	ctx["checkRunCount"] = checkCount
	ctx["statusContextCount"] = statusCount
	roll := map[string]any{"commit": commit(r, oid), "contexts": ctx}
	obj := commit(r, oid)
	obj["__typename"] = "Commit"
	obj["statusCheckRollup"] = roll
	res := identity(r)
	res["object"] = obj
	return raw(t, res)
}

func TestAliasPartialErrorsAndBigIDs(t *testing.T) {
	aliases := []string{"r0", "r1", "r2", "r3"}
	e := []byte(`{"data":{"rateLimit":{"cost":1,"limit":5000,"remaining":4999,"resetAt":"2026-01-02T01:00:00Z"},"r0":{"ok":true},"r1":{"partial":true},"r2":null},"errors":[{"path":["r1","pullRequests"]}]}`)
	got, err := qualifiedAliases(e, aliases)
	if err != nil || len(got) != 1 || got["r0"] == nil {
		t.Fatalf("%v %v", got, err)
	}
	for _, invalid := range []string{
		`{"data":{"rateLimit":{"cost":1,"limit":5000,"remaining":4999,"resetAt":"2026-01-02T01:00:00Z"},"r0":{}},"errors":[{"message":"no path"}]}`,
		`{"data":{"rateLimit":{"cost":1,"limit":5000,"remaining":4999,"resetAt":"2026-01-02T01:00:00Z"},"r0":{}},"errors":[{"path":["unexpected"]}]}`,
		`{"data":{"rateLimit":{"cost":1,"limit":5000,"remaining":4999,"resetAt":"2026-01-02T01:00:00Z"},"r0":{}},"errors":[{"path":["rateLimit"]}]}`,
		`{"data":{"rateLimit":{"cost":1,"limit":5000,"remaining":4999,"resetAt":"2026-01-02T01:00:00Z"},"newAlias":{}}}`,
		`{"data":{"r0":{}}}`,
		`{"data":{"rateLimit":null,"r0":{}}}`,
	} {
		if _, err := qualifiedAliases([]byte(invalid), aliases); err == nil {
			t.Fatalf("accepted %s", invalid)
		}
	}
	for _, v := range []string{`4123456789`, `"4123456789"`} {
		var id BigID
		if json.Unmarshal([]byte(v), &id) != nil || id != alpha.FullDatabaseID {
			t.Fatal(v, id)
		}
	}
	for _, v := range []string{`1.2`, `-1`, `1e5`, `"01"`, `null`, `9223372036854775808`} {
		var id BigID
		if json.Unmarshal([]byte(v), &id) == nil {
			t.Fatal("invalid id", v)
		}
	}
}
func TestExactInventoryPagesAndZero(t *testing.T) {
	i := Inventory{Want: alpha}
	if e := i.add(repoPage(t, alpha, 3, true, "opaque-cursor", pr(1, alpha, sha), pr(2, alpha, sha)), ""); e != nil || i.complete() {
		t.Fatal(e)
	}
	if e := i.add(repoPage(t, alpha, 3, false, "", pr(3, alpha, otherSHA)), "opaque-cursor"); e != nil || !i.complete() || len(i.Heads) != 2 || len(i.Heads[sha]) != 2 {
		t.Fatal(e, i)
	}
	zero := Inventory{Want: beta}
	if e := zero.add(repoPage(t, beta, 0, false, ""), ""); e != nil || !zero.complete() || len(zero.Heads) != 0 {
		t.Fatal(e, zero)
	}
	fork := Inventory{Want: alpha}
	if e := fork.add(repoPage(t, alpha, 1, false, "", pr(1, beta, sha)), ""); e != nil || fork.complete() || fork.UnknownAssociations != 1 {
		t.Fatal(e, fork)
	}
	wrong := Inventory{Want: alpha}
	if e := wrong.add(repoPage(t, beta, 0, false, ""), ""); e == nil || wrong.complete() {
		t.Fatal("wrong numeric ID")
	}
	for _, name := range []string{"total-shift", "cursor-repeat", "duplicate-pr", "short-terminal"} {
		t.Run(name, func(t *testing.T) {
			i := Inventory{Want: alpha}
			if e := i.add(repoPage(t, alpha, 3, true, "cursor1", pr(1, alpha, sha)), ""); e != nil {
				t.Fatal(e)
			}
			total, next, cursor, number := 3, true, "cursor2", 2
			switch name {
			case "total-shift":
				total = 4
			case "cursor-repeat":
				cursor = "cursor1"
			case "duplicate-pr":
				number = 1
			case "short-terminal":
				next = false
			}
			e := i.add(repoPage(t, alpha, total, next, cursor, pr(number, alpha, sha)), "cursor1")
			if e == nil || i.complete() {
				t.Fatal(name, "not fail-closed")
			}
		})
	}
}
func TestTypedRollupSeparateContextsAndNativeProof(t *testing.T) {
	receipt := map[string]AppReceipt{"A_github-actions": {ID: "A_github-actions", Slug: "github-actions", Owner: "github", NumericID: 99}}
	h := Head{Want: alpha, SHA: sha}
	first := headPage(t, alpha, sha, 3, 2, true, "ctx1", check("CR_opaque_90000000001", "IN_PROGRESS", alpha, sha, "new-provider", 8), check("CR_opaque_90000000002", "IN_PROGRESS", alpha, sha, "github-actions", 99))
	final := headPage(t, alpha, sha, 3, 2, false, "", check("CR_opaque_90000000003", "QUEUED", alpha, sha, "arbitrary", 9), status("SC_node1", "new-status", "PENDING", alpha, sha), status("SC_node2", "other", "FAILURE", alpha, sha))
	if e := h.add(first, "", receipt); e != nil || h.complete(true) {
		t.Fatal(e)
	}
	if e := h.add(final, "ctx1", receipt); e != nil {
		t.Fatal(e)
	}
	running, pending, completed, sp, st, checksOK, statusOK := h.qualifiedCounts(true)
	if running != 1 || pending != 1 || completed != 0 || sp != 1 || st != 1 || !checksOK || !statusOK {
		t.Fatal("wrong filtered counts", running, pending, completed, sp, st, checksOK, statusOK)
	}
	running, _, _, _, _, checksOK, _ = h.qualifiedCounts(false)
	if !checksOK || running != 2 {
		t.Fatal("native inclusion mismatch")
	}
	unknown := Head{Want: alpha, SHA: sha}
	if unknown.add(first, "", nil) != nil || unknown.add(final, "ctx1", nil) != nil {
		t.Fatal("valid unknown app identity rejected")
	}
	running, _, _, sp, _, checksOK, statusOK = unknown.qualifiedCounts(true)
	if checksOK || !statusOK || running != 0 || sp != 1 || !unknown.NativeUnknown {
		t.Fatal("unknown native metadata did not isolate check exclusion coverage")
	}
	zero := Head{Want: alpha, SHA: sha}
	if zero.add(headPage(t, alpha, sha, 0, 0, false, ""), "", nil) != nil || !zero.complete(true) {
		t.Fatal("explicit zero not accepted")
	}
}
func TestGraphQLIncompleteRollupNeverQualifiesZero(t *testing.T) {
	for _, name := range []string{"null-rollup", "wrong-repo", "wrong-head", "wrong-suite-head", "duplicate", "wrong-type", "expected-status", "total-type-mismatch", "missing-count", "wrong-cursor", "count-shift"} {
		t.Run(name, func(t *testing.T) {
			row := check("opaque", "IN_PROGRESS", alpha, sha, "provider", 8)
			var v []byte
			switch name {
			case "null-rollup":
				obj := commit(alpha, sha)
				obj["__typename"] = "Commit"
				obj["statusCheckRollup"] = nil
				res := identity(alpha)
				res["object"] = obj
				v = raw(t, res)
			case "wrong-repo":
				v = headPage(t, beta, sha, 0, 0, false, "")
			case "wrong-head":
				v = headPage(t, alpha, otherSHA, 0, 0, false, "")
			case "wrong-suite-head":
				v = headPage(t, alpha, sha, 1, 0, false, "", check("other", "IN_PROGRESS", alpha, otherSHA, "provider", 8))
			case "duplicate":
				v = headPage(t, alpha, sha, 2, 0, false, "", row, row)
			case "wrong-type":
				row["__typename"] = "FutureContext"
				v = headPage(t, alpha, sha, 1, 0, false, "", row)
			case "expected-status":
				v = headPage(t, alpha, sha, 0, 1, false, "", status("opaque", "status", "EXPECTED", alpha, sha))
			case "total-type-mismatch":
				v = headPage(t, alpha, sha, 0, 1, false, "", row)
			case "missing-count":
				good := headPage(t, alpha, sha, 0, 0, false, "")
				var d map[string]any
				_ = json.Unmarshal(good, &d)
				delete(d["object"].(map[string]any)["statusCheckRollup"].(map[string]any)["contexts"].(map[string]any), "checkRunCount")
				v = raw(t, d)
			default:
				v = headPage(t, alpha, sha, 2, 0, true, "cursor1", row)
			}
			h := Head{Want: alpha, SHA: sha}
			e := h.add(v, "", nil)
			if name == "wrong-cursor" || name == "count-shift" {
				if e != nil {
					t.Fatal(e)
				}
				total, cursor := 2, "wrong"
				if name == "count-shift" {
					total = 3
					cursor = "cursor1"
				}
				e = h.add(headPage(t, alpha, sha, total, 0, false, "", check("opaque2", "IN_PROGRESS", alpha, sha, "provider", 8)), cursor, nil)
			}
			if e == nil || h.complete(true) {
				t.Fatal(name, "wrongly accepted")
			}
			r, p, c, sp, st, ok, sok := h.qualifiedCounts(true)
			if r+p+c+sp+st != 0 || ok || sok {
				t.Fatal("partial result is not qualified zero")
			}
		})
	}
}
func TestBoundedAliasFeasibilityAndPointsEvidence(t *testing.T) {
	for _, tc := range []struct{ heads, want int }{{10, 6}, {20, 8}, {36, 12}} {
		got := aliasRequestLowerBound(19, tc.heads, 0, 5)
		if got != tc.want {
			t.Fatal(got, tc)
		}
		t.Logf("offline lower-bound 19 repos / %d heads / <=5 aliases = %d GraphQL requests before continuation and parity", tc.heads, got)
	}
	if aliasRequestLowerBound(19, 20, 2, 5) != 10 || aliasRequestLowerBound(19, 20, 0, 6) != -1 {
		t.Fatal("bounded alias model")
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	good := RateEvidence{Cost: 1, Limit: 5000, Remaining: 1001, ResetAt: now.Add(time.Hour)}
	if !good.reserveAvailable(now) {
		t.Fatal("known positive reserve")
	}
	good.Remaining = 1000
	if good.reserveAvailable(now) {
		t.Fatal("reserve breached")
	}
	good.Remaining = 4999
	good.Cost = 0
	if good.reserveAvailable(now) {
		t.Fatal("unknown point cost expanded")
	}
}

func TestOnlyVerifiedNativeSkippedMayHaveUnavailableTiming(t *testing.T) {
	for _, tc := range []struct {
		name, slug, owner, conclusion string
		qualifies                     bool
	}{
		{"verified skipped", "github-actions", "github", "SKIPPED", true},
		{"unknown owner skipped", "github-actions", "", "SKIPPED", false},
		{"other owner skipped", "github-actions", "other", "SKIPPED", false},
		{"external skipped", "arbitrary", "github", "SKIPPED", false},
		{"native success", "github-actions", "github", "SUCCESS", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := check("opaque", "COMPLETED", alpha, sha, tc.slug, 99)
			r["conclusion"] = tc.conclusion
			r["startedAt"] = "2026-01-01T00:00:02Z"
			r["completedAt"] = "2026-01-01T00:00:01Z"
			receipt := map[string]AppReceipt{"A_" + tc.slug: {ID: "A_" + tc.slug, Slug: tc.slug, Owner: tc.owner, NumericID: 99}}
			h := Head{Want: alpha, SHA: sha}
			e := h.add(headPage(t, alpha, sha, 1, 0, false, "", r), "", receipt)
			if (e == nil) != tc.qualifies {
				t.Fatal("wrong timing disposition", e)
			}
			if tc.qualifies {
				r, p, c, _, _, ok, _ := h.qualifiedCounts(false)
				if !ok || r != 0 || p != 0 || c != 1 || h.TimingUnavailable != 1 {
					t.Fatal("timing must not infer running/pending/duration")
				}
			} else if h.complete(false) {
				t.Fatal("unverified row qualified")
			}
		})
	}
}
