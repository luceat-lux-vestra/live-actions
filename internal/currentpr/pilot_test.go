package currentpr

import (
	"context"
	"encoding/json"
	"github.com/gateixeira/live-actions/internal/database"
	"os"
	"testing"
	"time"
)

// The public pilot shape is anonymized: only the typed source cardinality,
// enum values, timestamp ordering, app-owner classification relationship
// and connection structure are retained. It is not a live provider receipt.
func TestCurrentGraphQLWorkerSanitizedPublicPilot(t *testing.T) {
	readFile := func(name string) []byte {
		t.Helper()
		b, e := os.ReadFile("testdata/" + name)
		if e != nil {
			t.Fatal(e)
		}
		return b
	}
	var receipts []AppReceipt
	if e := json.Unmarshal(readFile("public-pilot-app-receipts-sanitized.json"), &receipts); e != nil || len(receipts) != 10 {
		t.Fatal(e)
	}
	apps := map[string]AppReceipt{}
	for _, r := range receipts {
		apps[r.ID] = r
	}
	inv := database.CurrentPRRepositoryInventory{Repositories: []database.CurrentPRRepository{{ID: int64(alpha.FullDatabaseID), Name: alpha.NameWithOwner}}}
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	var w Worker
	calls := 0
	reader := func(_ context.Context, req BatchRequest, _ int) (BatchPage, error) {
		calls++
		if len(req.Aliases) != 1 || req.Variables["name0"] != "alpha" || req.Variables["owner0"] != "owner" {
			t.Fatal("scope")
		}
		if calls == 1 {
			return BatchPage{Body: batchBody(t, map[string]json.RawMessage{"a0": repoPage(t, alpha, 1, false, "", pr(1, alpha, sha))}, RateEvidence{Cost: 1, Limit: 5000, Remaining: 4999, ResetAt: now.Add(time.Hour)}, nil), ActualDispatches: 1}, nil
		}
		if calls != 2 || req.Variables["sha0"] != sha {
			t.Fatal("scope or duplicate call")
		}
		return BatchPage{Body: readFile("public-pilot-shape-sanitized.json"), ActualDispatches: 1}, nil
	}
	n, e := w.Advance(context.Background(), inv, reader, func() time.Time { return now }, 30*time.Minute, 10, 2, apps)
	if e != nil || n != 2 {
		t.Fatal(e, n)
	}
	s := w.Summary(inv, now, time.Minute*30, true)
	if !s.Checks.Complete || !s.Statuses.Complete || s.Checks.Running != 0 || s.Checks.Pending != 0 || s.Checks.Terminal != 10 || s.Statuses.Terminal != 5 || s.Checks.TimingUnavailable != 0 {
		t.Fatal("sanitized exact shape mismatch", s)
	}
	all := w.Summary(inv, now, time.Minute*30, false)
	if !all.Checks.Complete || all.Checks.Terminal != 60 || all.Checks.TimingUnavailable != 12 {
		t.Fatal("native-inclusive mismatch", all)
	}
	external := w.View().Summary(inv, now, 30*time.Minute, int64(alpha.FullDatabaseID), 2, false, true)
	if !external.Checks.Complete || external.Checks.Terminal == 0 || external.Checks.TimingUnavailable != 0 {
		t.Fatal("provider selection must not inherit another supplier's unavailable timing", external)
	}
	native := w.View().Summary(inv, now, 30*time.Minute, int64(alpha.FullDatabaseID), 1, false, true)
	if !native.Checks.Complete || native.Checks.Terminal != 50 || native.Checks.TimingUnavailable != 12 {
		t.Fatal("selected native timing must remain visible", native)
	}
}
