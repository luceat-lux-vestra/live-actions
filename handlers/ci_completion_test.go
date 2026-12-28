package handlers

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/config"
	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

const fixtureHead = "0123456789012345678901234567890123456789"

func ciTestEvent(id, attempt int64, delivery, action, status, conclusion string, at time.Time) admissionFixture {
	// Exact native integer fields deliberately permit IDs beyond JS safe
	// integer range. Untrusted provider html_url/title are not emitted.
	payload := fmt.Sprintf(`{"action":%q,"repository":{"name":"fixture","id":9223372036854775807,"full_name":"owner/fixture","url":"https://api.github.com/repos/owner/fixture"},"workflow_run":{"id":%d,"name":"Build CI","status":%q,"run_attempt":%d,"head_sha":%q,"html_url":"https://example.invalid/not-trusted","display_title":"private title ignored","created_at":%q,"run_started_at":%q,"updated_at":%q,"conclusion":%q,"repository":{"id":9223372036854775807,"full_name":"owner/fixture"}}}`,
		action, id, status, attempt, fixtureHead, at.Add(-time.Minute).UTC().Format(time.RFC3339), at.Add(-time.Second).UTC().Format(time.RFC3339), at.UTC().Format(time.RFC3339), conclusion)
	return admissionFixture{"workflow_run", delivery, payload}
}

func TestCICompletionProjectionParityAndStrictIdentity(t *testing.T) {
	at := time.Date(2026, 12, 25, 10, 11, 12, 0, time.UTC)
	got, ok := projectCICompletion([]byte(ciTestEvent(9007199254740993, 2, "id", "completed", "completed", "success", at).payload), "owner", at.Add(-time.Second), at.Add(time.Second), at.Add(2*time.Second), CIClockStrict)
	require.True(t, ok)
	require.Equal(t, CICompletionCandidate{
		Tag:          "5011ccaf9e96886da443e8cab700bf4b254a7cda4ab5c55eb31bd84ba0c28fef",
		RepositoryID: "9223372036854775807", Repository: "owner/fixture", RunID: "9007199254740993", Attempt: "2",
		WorkflowName: "Build CI", Head: fixtureHead, Conclusion: "success", CompletedAt: "2026-12-25T10:11:12.000Z",
		ReceivedAt: "2026-12-25T10:11:13.000Z", ValidUntil: "2026-12-25T10:16:12.000Z", URL: "https://github.com/owner/fixture/actions/runs/9007199254740993"}, got)
	encoded, err := json.Marshal(got)
	require.NoError(t, err)
	var object map[string]any
	require.NoError(t, json.Unmarshal(encoded, &object))
	require.Len(t, object, 12)
	require.NotContains(t, string(encoded), "private title")
	require.NotContains(t, string(encoded), "example.invalid")
	t.Logf("CI_CONTRACT_JSON=%s", encoded)
	raw := ciTestEvent(42, 2, "id", "completed", "completed", "success", at).payload
	for _, tc := range []struct{ name, from, to string }{
		{"raw nonterminal", "\"status\":\"completed\"", "\"status\":\"in_progress\""},
		{"action differs", "\"action\":\"completed\"", "\"action\":\"requested\""},
		{"unknown conclusion", "\"conclusion\":\"success\"", "\"conclusion\":\"unknown\""},
		{"missing attempt", "\"run_attempt\":2,", ""},
		{"zero attempt", "\"run_attempt\":2", "\"run_attempt\":0"},
		{"fractional attempt", "\"run_attempt\":2", "\"run_attempt\":2.1"},
		{"oversized id", "9223372036854775807", "9223372036854775808"},
		{"duplicate id", "\"id\":42", "\"id\":42,\"ID\":43"},
		{"non-ASCII key alias", `"status":"completed"`, `"status":"completed","ſtatus":"in_progress"`},

		{"nested repo mismatch", "\"repository\":{\"id\":9223372036854775807", "\"repository\":{\"id\":1"},
		{"nested repo null", "\"repository\":{\"id\":9223372036854775807,\"full_name\":\"owner/fixture\"}", "\"repository\":null"},
		{"bare repo mismatch", "\"name\":\"fixture\"", "\"name\":\"different\""},
		{"wrong owner", "owner/fixture", "other/fixture"},
		{"invalid head", fixtureHead, "not-a-head"},
		{"control workflow", "Build CI", "Build\\u202e CI"},
		{"invalid UTF16", "Build CI", "Build\\uD800"},
		{"name too long", "Build CI", strings.Repeat("a", 129)},
		{"invalid clock", "2026-12-25T10:11:12Z", "2026-12-25T10:11:12+00:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := strings.ReplaceAll(raw, tc.from, tc.to)
			require.NotEqual(t, raw, changed)
			_, ok := projectCICompletion([]byte(changed), "owner", at.Add(-time.Second), at.Add(time.Second), at.Add(2*time.Second), CIClockStrict)
			require.False(t, ok)
		})
	}
	for _, tc := range []struct {
		name                     string
		activated, received, now time.Time
	}{
		{"activation excludes history", at.Add(time.Second), at.Add(2 * time.Second), at.Add(3 * time.Second)},
		{"future provider", at.Add(-time.Second), at.Add(-time.Second), at},
		{"future receipt", at.Add(-time.Second), at.Add(2 * time.Second), at},
		{"expired", at.Add(-time.Second), at.Add(time.Second), at.Add(ciCompletionAge)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, ok := projectCICompletion([]byte(raw), "owner", tc.activated, tc.received, tc.now, CIClockStrict)
			require.False(t, ok)
		})
	}
	for _, conclusion := range []string{"success", "failure", "cancelled", "timed_out", "startup_failure", "skipped", "stale", "neutral", "action_required"} {
		raw := ciTestEvent(42, 2, "id", "completed", "completed", conclusion, at).payload
		c, ok := projectCICompletion([]byte(raw), "owner", at.Add(-time.Second), at.Add(time.Second), at.Add(2*time.Second), CIClockStrict)
		require.True(t, ok, conclusion)
		require.Equal(t, conclusion, c.Conclusion)
	}
}

func TestNativeCompletionClockSkewPreservesReceiptAndFreshness(t *testing.T) {
	completed := time.Date(2026, 12, 27, 7, 46, 33, 0, time.UTC)
	raw := []byte(ciTestEvent(42, 1, "synthetic", "completed", "completed", "success", completed).payload)
	activated := completed.Add(-time.Minute)
	for _, skew := range []time.Duration{41 * time.Millisecond, 64 * time.Millisecond, 2 * time.Second, 3 * time.Second} {
		t.Run(skew.String(), func(t *testing.T) {
			received := completed.Add(-skew)
			now := received.Add(time.Millisecond)
			_, strict := projectCICompletion(raw, "owner", activated, received, now, CIClockStrict)
			require.False(t, strict, "legacy provider-attested mode remains strict")
			c, ok := projectCICompletion(raw, "owner", activated, received, now, CIClockNativeReceipt)
			require.True(t, ok)
			require.Equal(t, completed.Format(ciCompletionTimeLayout), c.CompletedAt)
			require.Equal(t, received.Format(ciCompletionTimeLayout), c.ReceivedAt)
			require.Equal(t, received.Add(ciCompletionAge).Format(ciCompletionTimeLayout), c.ValidUntil)
			_, ok = projectCICompletion(raw, "owner", activated, received, received.Add(ciCompletionAge-time.Millisecond), CIClockNativeReceipt)
			require.True(t, ok)
			_, ok = projectCICompletion(raw, "owner", activated, received, received.Add(ciCompletionAge), CIClockNativeReceipt)
			require.False(t, ok, "skew must not extend expiry")
		})
	}
	for _, tc := range []struct {
		name                     string
		activated, received, now time.Time
	}{
		{"over skew", activated, completed.Add(-3*time.Second - time.Millisecond), completed},
		{"future receipt", activated, completed, completed.Add(-time.Millisecond)},
		{"receipt preactivation", completed.Add(-time.Second), completed.Add(-2 * time.Second), completed},
		{"completion preactivation", completed.Add(time.Millisecond), completed.Add(time.Second), completed.Add(time.Second)},
		{"old completion", activated, completed.Add(time.Second), completed.Add(ciCompletionAge)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, ok := projectCICompletion(raw, "owner", tc.activated, tc.received, tc.now, CIClockNativeReceipt)
			require.False(t, ok)
		})
	}
}

func TestNativeProjectionFractionalReceiptBoundaryAndInvalidPolicy(t *testing.T) {
	completed := time.Date(2026, 12, 27, 7, 46, 33, 0, time.UTC)
	raw := []byte(ciTestEvent(42, 1, "synthetic", "completed", "completed", "success", completed).payload)
	activated := completed.Add(-time.Minute)
	// The provider stamp has integral millisecond precision. Even the last
	// nanosecond of the receipt millisecond obeys the inclusive clock bound.
	for _, received := range []time.Time{
		completed.Add(-3*time.Second + time.Nanosecond),
		completed.Add(-3*time.Second + time.Millisecond - time.Nanosecond),
		completed.Add(-3 * time.Second),
	} {
		c, ok := projectCICompletion(raw, "owner", activated, received, completed, CIClockNativeReceipt)
		require.True(t, ok)
		require.Equal(t, completed.Add(-3*time.Second).Format(ciCompletionTimeLayout), c.ReceivedAt)
		require.Equal(t, completed.Add(-3*time.Second+ciCompletionAge).Format(ciCompletionTimeLayout), c.ValidUntil)
	}
	_, ok := projectCICompletion(raw, "owner", activated, completed.Add(-3*time.Second-time.Nanosecond), completed, CIClockNativeReceipt)
	require.False(t, ok)
	_, ok = projectCICompletion(raw, "owner", activated, completed, completed, CICompletionClockPolicy(255))
	require.False(t, ok, "unknown policy must fail closed")
}

type ciFixture struct {
	router *gin.Engine
	cfg    *config.Config
	h      *WebhookHandler
	db     database.DatabaseInterface
	w, r   *sql.DB
	calls  chan CICompletionCandidate
	proofs chan CICompletionOrigin
	at     time.Time
}

func newCIFixture(t *testing.T) *ciFixture {
	router, cfg := setupWebhookTest()
	w, r, err := database.InitDB(filepath.Join(t.TempDir(), "ci.db"))
	require.NoError(t, err)
	db := database.NewDBWrapper(w, r)
	f := &ciFixture{router: router, cfg: cfg, db: db, w: w, r: r, calls: make(chan CICompletionCandidate, 20), proofs: make(chan CICompletionOrigin, 20), at: time.Now().UTC().Truncate(time.Second)}
	// Independent synthetic live-origin allowlist stands in for authoritative
	// provenance; it is not a production policy or static portfolio list.
	d, err := newCICompletionDispatcher(CICompletionOptions{Owner: "owner", ActivatedAt: f.at.Add(-time.Minute),
		ProveLiveDelivery: func(ctx context.Context, o CICompletionOrigin) bool {
			f.proofs <- o
			if !strings.HasPrefix(o.DeliveryID, "live-") {
				return false
			}
			var outcome string
			var effect int
			err := r.QueryRowContext(ctx, "SELECT outcome,native_effect_committed FROM webhook_admission_receipts WHERE delivery_id=?", o.DeliveryID).Scan(&outcome, &effect)
			return err == nil && outcome == "processed" && effect == 1
		},
		Deliver: func(_ context.Context, c CICompletionCandidate) error { f.calls <- c; return nil },
	}, time.Now)
	require.NoError(t, err)
	h := newWebhookHandler(cfg, db, nil, nil)
	h.ciCompletion = d
	f.h = h
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())
	t.Cleanup(func() {
		h.Shutdown()
		select {
		case <-d.done:
		case <-time.After(time.Second):
			t.Error("dispatcher did not exit")
		}
		db.StopExternalQueries()
		w.Close()
		r.Close()
	})
	return f
}
func (f *ciFixture) send(t *testing.T, event admissionFixture, code int) {
	t.Helper()
	res := sendAdmission(f.router, f.cfg, event, context.Background())
	require.Equal(t, code, res.Code, res.Body.String())
}
func (f *ciFixture) pending(t *testing.T, id string) *models.OrderedEvent {
	t.Helper()
	events, err := f.db.GetPendingEventsGrouped(context.Background(), 100)
	require.NoError(t, err)
	for _, e := range events {
		if e.Sequence.DeliveryID == id {
			return e
		}
	}
	t.Fatalf("missing exact pending event %q", id)
	return nil
}
func (f *ciFixture) apply(t *testing.T, id string) {
	t.Helper()
	require.NoError(t, f.h.processOrderedEventContext(context.Background(), f.pending(t, id)))
}
func (f *ciFixture) receipt(t *testing.T, id string, outcome string, effect int) {
	t.Helper()
	var got string
	var committed int
	require.NoError(t, f.r.QueryRow("SELECT outcome,native_effect_committed FROM webhook_admission_receipts WHERE delivery_id=?", id).Scan(&got, &committed))
	require.Equal(t, outcome, got)
	require.Equal(t, effect, committed)
}
func (f *ciFixture) notified(t *testing.T, id string, runID, attempt, conclusion string) {
	t.Helper()
	select {
	case proof := <-f.proofs:
		require.Equal(t, id, proof.DeliveryID)
	case <-time.After(time.Second):
		t.Fatal("missing provenance check")
	}
	select {
	case got := <-f.calls:
		require.Equal(t, runID, got.RunID)
		require.Equal(t, attempt, got.Attempt)
		require.Equal(t, conclusion, got.Conclusion)
	case <-time.After(time.Second):
		t.Fatal("missing candidate after committed receipt")
	}
}
func (f *ciFixture) noNotify(t *testing.T) {
	t.Helper()
	select {
	case got := <-f.calls:
		t.Fatalf("unexpected notification %s", got.Tag)
	case <-time.After(30 * time.Millisecond):
	}
	select {
	case p := <-f.proofs:
		t.Fatalf("unexpected provenance check %s", p.DeliveryID)
	default:
	}
}

func TestCICompletionSignedIngressExactCommitAndRerun(t *testing.T) {
	f := newCIFixture(t)
	start := ciTestEvent(9007199254740993, 1, "live-start", "in_progress", "in_progress", "", f.at)
	f.send(t, start, http.StatusAccepted)
	f.apply(t, start.delivery)
	f.receipt(t, start.delivery, "processed", 1)
	f.noNotify(t)
	event := ciTestEvent(9007199254740993, 1, "live-finish", "completed", "completed", "success", f.at)
	f.send(t, event, http.StatusAccepted)
	f.apply(t, event.delivery)
	f.receipt(t, event.delivery, "processed", 1)
	f.notified(t, event.delivery, "9007199254740993", "1", "success")
	f.send(t, event, http.StatusOK)
	f.noNotify(t)
	duplicate := event
	duplicate.delivery = "live-same-attempt-distinct-guid"
	f.send(t, duplicate, http.StatusAccepted)
	f.apply(t, duplicate.delivery)
	f.receipt(t, duplicate.delivery, "processed", 0)
	f.noNotify(t)
	next := ciTestEvent(9007199254740993, 2, "live-next-attempt", "completed", "completed", "cancelled", f.at)
	f.send(t, next, http.StatusAccepted)
	f.apply(t, next.delivery)
	f.receipt(t, next.delivery, "processed", 1)
	f.notified(t, next.delivery, "9007199254740993", "2", "cancelled")
	f.noNotify(t)
	var status, conclusion string
	var attempt int
	require.NoError(t, f.r.QueryRow("SELECT status,conclusion,run_attempt FROM workflow_runs WHERE id=9007199254740993").Scan(&status, &conclusion, &attempt))
	require.Equal(t, "completed", status)
	require.Equal(t, "cancelled", conclusion)
	require.Equal(t, 2, attempt)
}

func TestCICompletionDefaultOffAndActualWorker(t *testing.T) {
	router, cfg := setupWebhookTest()
	w, r, e := database.InitDB(filepath.Join(t.TempDir(), "source.db"))
	require.NoError(t, e)
	defer w.Close()
	defer r.Close()
	db := database.NewDBWrapper(w, r)
	defer db.StopExternalQueries()
	off := newWebhookHandler(cfg, db, nil, nil)
	require.Nil(t, off.ciCompletion)
	off.Shutdown()
	normal := NewWebhookHandler(cfg, db)
	require.Nil(t, normal.ciCompletion)
	normal.Shutdown() // normal constructor unchanged
	// Start/stop the actual optional source only with both injected adapters.
	at := time.Now().UTC().Truncate(time.Second)
	calls := make(chan CICompletionCandidate, 1)
	_, e = NewWebhookHandlerWithCICompletion(cfg, db, nil, nil, CICompletionOptions{Owner: "owner", ActivatedAt: at, ProveLiveDelivery: func(context.Context, CICompletionOrigin) bool { return true }, Deliver: func(context.Context, CICompletionCandidate) error { return nil }})
	require.Error(t, e) // unspecified host is not a trustworthy github.com source
	cfg.Vars.GitHubHost = "github.com"
	_, e = NewWebhookHandlerWithCICompletion(cfg, db, nil, nil, CICompletionOptions{Owner: "owner", ActivatedAt: at})
	require.Error(t, e)
	h, e := NewWebhookHandlerWithCICompletion(cfg, db, nil, nil, CICompletionOptions{Owner: "owner", ActivatedAt: at.Add(-time.Minute), ProveLiveDelivery: func(context.Context, CICompletionOrigin) bool { return true }, Deliver: func(_ context.Context, c CICompletionCandidate) error { calls <- c; return nil }})
	require.NoError(t, e)
	defer h.Shutdown()
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())
	event := ciTestEvent(12345, 1, "actual-worker", "completed", "completed", "failure", at)
	require.Equal(t, http.StatusAccepted, sendAdmission(router, cfg, event, context.Background()).Code)
	select {
	case got := <-calls:
		require.Equal(t, "failure", got.Conclusion)
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not deliver synthetic postcommit event")
	}
	var n int
	require.NoError(t, r.QueryRow("SELECT count(*) FROM webhook_admission_receipts WHERE delivery_id=? AND outcome='processed' AND native_effect_committed=1", event.delivery).Scan(&n))
	require.Equal(t, 1, n)
}

func TestCICompletionSuppressDirectLegacyRecoveryEnrichmentAndReconciliation(t *testing.T) {
	f := newCIFixture(t)
	direct := ciTestEvent(101, 1, "live-direct", "completed", "completed", "success", f.at)
	require.Equal(t, http.StatusAccepted, f.h.Ingest(context.Background(), direct.eventType, direct.delivery, []byte(direct.payload)).Status)
	f.apply(t, direct.delivery)
	f.receipt(t, direct.delivery, "processed", 1)
	f.noNotify(t)
	// Invalid signed origin is never admitted at all.
	invalid := ciTestEvent(102, 1, "live-invalid", "completed", "completed", "success", f.at)
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(invalid.payload))
	req.Header.Set(GitHubEventHeader, invalid.eventType)
	req.Header.Set(GitHubDeliveryHeader, invalid.delivery)
	req.Header.Set(GitHubSignatureHeader, "sha256=00")
	w := httptest.NewRecorder()
	f.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusUnauthorized, w.Code)
	f.noNotify(t)
	// Actual provider-style fresh manual recovery without independent proof
	// has normal durable behavior but never reaches the sink.
	unknown := ciTestEvent(103, 1, "unattested-recovery", "completed", "completed", "failure", f.at)
	f.send(t, unknown, http.StatusAccepted)
	f.apply(t, unknown.delivery)
	f.receipt(t, unknown.delivery, "processed", 1)
	select {
	case o := <-f.proofs:
		require.Equal(t, unknown.delivery, o.DeliveryID)
	case <-time.After(time.Second):
		t.Fatal("missing proof rejection fixture")
	}
	f.noNotify(t)
	f.h.SetCICompletionRecoveryMode(true)
	recovery := ciTestEvent(104, 1, "live-recovery", "completed", "completed", "success", f.at)
	f.send(t, recovery, http.StatusAccepted)
	f.h.SetCICompletionRecoveryMode(false)
	f.apply(t, recovery.delivery)
	f.receipt(t, recovery.delivery, "processed", 1)
	f.noNotify(t)
	prePause := ciTestEvent(105, 1, "live-before-pause", "completed", "completed", "success", f.at)
	f.send(t, prePause, http.StatusAccepted)
	f.h.SetCICompletionRecoveryMode(true)
	f.h.SetCICompletionRecoveryMode(false)
	f.apply(t, prePause.delivery)
	f.receipt(t, prePause.delivery, "processed", 1)
	f.noNotify(t)
	history := ciTestEvent(106, 1, "live-history", "completed", "completed", "success", f.at.Add(-2*time.Minute))
	f.send(t, history, http.StatusAccepted)
	f.apply(t, history.delivery)
	f.receipt(t, history.delivery, "processed", 1)
	f.noNotify(t)
	// The existing native domain path normalizes status from action; an
	// inconsistent optional-source raw status must only suppress the alert.
	ambiguous := ciTestEvent(110, 1, "live-ambiguous", "completed", "in_progress", "success", f.at)
	f.send(t, ambiguous, http.StatusAccepted)
	f.apply(t, ambiguous.delivery)
	f.receipt(t, ambiguous.delivery, "processed", 1)
	f.noNotify(t)
	var rawDomainStatus string
	require.NoError(t, f.r.QueryRow("SELECT status FROM workflow_runs WHERE id=110").Scan(&rawDomainStatus))
	require.Equal(t, "completed", rawDomainStatus)
	// A legacy spill can commit its normal domain effect with no durable
	// admission proof, and never acquires an eligible live marker.
	legacy := ciTestEvent(107, 1, "live-legacy-spill", "completed", "completed", "success", f.at)
	seq := models.EventSequence{EventID: legacy.delivery, DeliveryID: legacy.delivery, Timestamp: f.at, ReceivedAt: f.at}
	require.NoError(t, f.db.StoreWebhookEvent(context.Background(), &models.OrderedEvent{Sequence: seq, EventType: "workflow_run", RawPayload: []byte(legacy.payload), OrderingKey: "run_107", StatusPriority: 3}))
	f.apply(t, legacy.delivery)
	f.noNotify(t)
	var n int
	require.NoError(t, f.r.QueryRow("SELECT count(*) FROM webhook_admission_receipts WHERE delivery_id=?", legacy.delivery).Scan(&n))
	require.Zero(t, n)
	// Observe actual old attempt metadata enrichment: effect committed, no
	// lifecycle transition and no alert.
	old := models.WorkflowRun{ID: 108, RunAttempt: 0, Name: "Build CI", RepositoryName: "fixture", Status: models.JobStatusCompleted, Conclusion: "success", CreatedAt: f.at.Add(-time.Minute), UpdatedAt: f.at}
	changed, err := f.db.AddOrUpdateRun(context.Background(), old, old.UpdatedAt)
	require.NoError(t, err)
	require.True(t, changed)
	noTerminalBefore := ciObservationValue(t, "enabled", "no_new_terminal_mutation")
	enrich := ciTestEvent(108, 1, "live-enrich", "completed", "completed", "success", f.at)
	f.send(t, enrich, http.StatusAccepted)
	f.apply(t, enrich.delivery)
	f.receipt(t, enrich.delivery, "processed", 1)
	require.Equal(t, noTerminalBefore+1, ciObservationValue(t, "enabled", "no_new_terminal_mutation"))
	f.noNotify(t)
	require.NoError(t, f.r.QueryRow("SELECT run_attempt FROM workflow_runs WHERE id=108").Scan(&n))
	require.Equal(t, 1, n)
	// A direct reconciliation uses its existing compare-and-set API, not
	// the authenticated receipt path.
	old.ID = 109
	old.Status = models.JobStatusInProgress
	old.RunAttempt = 1
	old.Conclusion = ""
	old.UpdatedAt = f.at.Add(-time.Hour)
	old.CreatedAt = old.UpdatedAt
	changed, err = f.db.AddOrUpdateRun(context.Background(), old, old.UpdatedAt)
	require.NoError(t, err)
	require.True(t, changed)
	candidate, err := f.db.ListRunReconciliationCandidates(context.Background(), f.at, 108, 109, 1)
	require.NoError(t, err)
	require.Len(t, candidate, 1)
	old.Status = models.JobStatusCompleted
	old.Conclusion = "success"
	old.UpdatedAt = f.at
	changed, err = f.db.CompleteReconciledRun(context.Background(), candidate[0], old)
	require.NoError(t, err)
	require.True(t, changed)
	f.noNotify(t)
	job := admissionEvents[1]
	job.delivery = "live-job-completed"
	f.send(t, job, http.StatusAccepted)
	f.apply(t, job.delivery)
	f.receipt(t, job.delivery, "processed", 1)
	f.noNotify(t)
}

func TestCICompletionRollbackReceiptFailureAndStartupDuplicateNoAlert(t *testing.T) {
	f := newCIFixture(t)
	nativeErrorBefore := ciObservationValue(t, "enabled", "native_error")
	receiptErrorBefore := ciObservationValue(t, "enabled", "receipt_error")
	// Synthetic first native mutation fails. The same persisted delivery
	// later succeeds but its single in-memory first-attempt marker was consumed.
	event := ciTestEvent(201, 1, "live-native-rollback", "completed", "completed", "success", f.at)
	f.send(t, event, http.StatusAccepted)
	stored := f.pending(t, event.delivery)
	_, err := f.w.Exec("CREATE TRIGGER fail_native BEFORE INSERT ON workflow_runs WHEN NEW.id=201 BEGIN SELECT RAISE(ABORT,'fixture'); END")
	require.NoError(t, err)
	require.Error(t, f.h.processOrderedEventContext(context.Background(), stored))
	f.receipt(t, event.delivery, "pending", 0)
	require.Equal(t, nativeErrorBefore+1, ciObservationValue(t, "enabled", "native_error"))
	f.noNotify(t)
	_, err = f.w.Exec("DROP TRIGGER fail_native")
	require.NoError(t, err)
	require.NoError(t, f.h.processOrderedEventContext(context.Background(), stored))
	f.receipt(t, event.delivery, "processed", 1)
	f.noNotify(t)
	// Native transaction committed, but receipt finalization failed. Native
	// must survive, while a retry must not recreate notification authority.
	event = ciTestEvent(202, 1, "live-receipt-rollback", "completed", "completed", "success", f.at)
	f.send(t, event, http.StatusAccepted)
	stored = f.pending(t, event.delivery)
	_, err = f.w.Exec("CREATE TRIGGER fail_terminal BEFORE UPDATE OF outcome ON webhook_admission_receipts WHEN NEW.delivery_id='live-receipt-rollback' AND NEW.outcome='processed' BEGIN SELECT RAISE(ABORT,'fixture'); END")
	require.NoError(t, err)
	require.Error(t, f.h.processOrderedEventContext(context.Background(), stored))
	f.receipt(t, event.delivery, "pending", 1)
	require.Equal(t, receiptErrorBefore+1, ciObservationValue(t, "enabled", "receipt_error"))
	f.noNotify(t)
	_, err = f.w.Exec("DROP TRIGGER fail_terminal")
	require.NoError(t, err)
	require.NoError(t, f.h.processOrderedEventContext(context.Background(), stored))
	f.receipt(t, event.delivery, "processed", 1)
	f.noNotify(t)
	// A pre-existing durable receipt (even fresh and same GUID), observed on
	// startup or redelivered after not being initially eligible, is not "new".
	event = ciTestEvent(203, 1, "live-existing-pending", "completed", "completed", "success", f.at)
	require.Equal(t, http.StatusAccepted, f.h.Ingest(context.Background(), event.eventType, event.delivery, []byte(event.payload)).Status)
	f.send(t, event, http.StatusAccepted)
	f.apply(t, event.delivery)
	f.receipt(t, event.delivery, "processed", 1)
	f.noNotify(t)
	// An admission transaction failure also must not leave eligible state.
	event = ciTestEvent(204, 1, "unattested-admission-retry", "completed", "completed", "success", f.at)
	_, err = f.w.Exec("CREATE TRIGGER fail_admit BEFORE INSERT ON webhook_admission_receipts WHEN NEW.delivery_id='unattested-admission-retry' BEGIN SELECT RAISE(ABORT,'fixture'); END")
	require.NoError(t, err)
	f.send(t, event, http.StatusServiceUnavailable)
	f.noNotify(t)
	_, err = f.w.Exec("DROP TRIGGER fail_admit")
	require.NoError(t, err)
	f.send(t, event, http.StatusAccepted)
	f.apply(t, event.delivery)
	f.receipt(t, event.delivery, "processed", 1)
	select {
	case o := <-f.proofs:
		require.Equal(t, event.delivery, o.DeliveryID)
	case <-time.After(time.Second):
		t.Fatal("missing independent denial")
	}
	f.noNotify(t)
}

func TestCICompletionNonblockingBoundedDispatcherAndProvisionalRace(t *testing.T) {
	at := time.Now().UTC().Truncate(time.Second)
	queueFullBefore := ciObservationValue(t, "enabled", "queue_full")
	provisionalBefore := ciObservationValue(t, "enabled", "provisional_race")
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	attempts := make(chan CICompletionCandidate, ciCompletionQueueCap+2)
	d, e := newCICompletionDispatcher(CICompletionOptions{Owner: "owner", ActivatedAt: at.Add(-time.Minute), ProveLiveDelivery: func(context.Context, CICompletionOrigin) bool { return true }, Deliver: func(ctx context.Context, c CICompletionCandidate) error {
		once.Do(func() { close(entered) })
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		attempts <- c
		return nil
	}}, time.Now)
	require.NoError(t, e)
	defer func() {
		d.stop()
		select {
		case <-d.done:
		case <-time.After(time.Second):
			t.Error("worker shutdown blocked")
		}
	}()
	create := func(id int64) *models.OrderedEvent {
		event := ciTestEvent(id, 1, fmt.Sprintf("live-%d", id), "completed", "completed", "success", at)
		return &models.OrderedEvent{EventType: "workflow_run", RawPayload: []byte(event.payload), Persisted: true, Sequence: models.EventSequence{DeliveryID: event.delivery, ReceivedAt: at}}
	}
	captured := d.ingressGeneration()
	d.setRecoveryMode(true)
	d.setRecoveryMode(false)
	require.Nil(t, d.prepare(create(3), captured))
	raced := create(1)
	a := d.prepare(raced, d.ingressGeneration())
	require.NotNil(t, a)
	require.Nil(t, d.claim(raced))
	require.Equal(t, provisionalBefore+1, ciObservationValue(t, "enabled", "provisional_race"))
	d.finish(a, database.AdmissionNew, nil)
	require.Nil(t, d.claim(raced))
	ready := func(id int64) *ciAdmission {
		ev := create(id)
		a := d.prepare(ev, d.ingressGeneration())
		require.NotNil(t, a)
		d.finish(a, database.AdmissionNew, nil)
		return d.claim(ev)
	}
	first := ready(2)
	require.NotNil(t, first)
	d.enqueue(first)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	// While the adapter is blocked, enqueue returns synchronously and the
	// buffer and dedup ledger remain finite. Duplicate claims do not fan out.
	for i := 0; i < ciCompletionQueueCap+20; i++ {
		a := ready(int64(100 + i))
		require.NotNil(t, a)
		d.enqueue(a)
		d.enqueue(a)
	}
	require.Len(t, d.queue, ciCompletionQueueCap)
	require.Equal(t, queueFullBefore+20, ciObservationValue(t, "enabled", "queue_full"), "full queue records each distinct lost marker once")
	d.setRecoveryMode(true)
	d.setRecoveryMode(false)
	close(release)
	// Worker can finish its already-started send; queued obsolete epoch
	// never starts another delivery. Recovery mode cannot undo the past.
	select {
	case <-attempts:
	case <-time.After(time.Second):
		t.Fatal("first send did not complete")
	}
	require.Eventually(t, func() bool { return len(d.queue) == 0 }, time.Second, time.Millisecond)
	require.Empty(t, attempts)
}

// Exercise the same signed HTTP entry point while the optional notification
// adapter is blocked, then returns an error. Native work and durable
// receipts remain independent of that worker; no automatic send retry.
func TestCICompletionBlockedAdapterCannotBlockNativeAdmission(t *testing.T) {
	router, cfg := setupWebhookTest()
	cfg.Vars.GitHubHost = "github.com"
	w, r, err := database.InitDB(filepath.Join(t.TempDir(), "blocked-adapter.db"))
	require.NoError(t, err)
	defer w.Close()
	defer r.Close()
	db := database.NewDBWrapper(w, r)
	defer db.StopExternalQueries()
	at := time.Now().UTC().Truncate(time.Second)
	entered := make(chan CICompletionCandidate, 4)
	release := make(chan struct{})
	h, err := NewWebhookHandlerWithCICompletion(cfg, db, nil, nil, CICompletionOptions{Owner: "owner", ActivatedAt: at.Add(-time.Minute), ProveLiveDelivery: func(context.Context, CICompletionOrigin) bool { return true }, Deliver: func(ctx context.Context, c CICompletionCandidate) error {
		entered <- c
		if c.RunID == "401" {
			select {
			case <-release:
				return fmt.Errorf("synthetic sink failure")
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		panic("synthetic adapter panic")
	}})
	require.NoError(t, err)
	defer h.Shutdown()
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())
	a := ciTestEvent(401, 1, "live-blocked-adapter", "completed", "completed", "success", at)
	b := ciTestEvent(402, 1, "live-while-blocked", "completed", "completed", "success", at)
	c := ciTestEvent(403, 1, "live-after-panic", "completed", "completed", "failure", at)
	require.Equal(t, http.StatusAccepted, sendAdmission(router, cfg, a, context.Background()).Code)
	select {
	case v := <-entered:
		require.Equal(t, "401", v.RunID)
	case <-time.After(time.Second):
		t.Fatal("first adapter did not start")
	}
	require.Equal(t, http.StatusAccepted, sendAdmission(router, cfg, b, context.Background()).Code)
	require.Eventually(t, func() bool {
		var count int
		return r.QueryRow("SELECT count(*) FROM webhook_admission_receipts WHERE delivery_id IN (?,?) AND outcome='processed' AND native_effect_committed=1", a.delivery, b.delivery).Scan(&count) == nil && count == 2
	}, time.Second, time.Millisecond)
	close(release)
	select {
	case v := <-entered:
		require.Equal(t, "402", v.RunID)
	case <-time.After(time.Second):
		t.Fatal("second adapter did not start")
	}
	require.Equal(t, http.StatusAccepted, sendAdmission(router, cfg, c, context.Background()).Code)
	select {
	case v := <-entered:
		require.Equal(t, "403", v.RunID)
	case <-time.After(time.Second):
		t.Fatal("worker did not survive adapter panic")
	}
	require.Equal(t, http.StatusOK, sendAdmission(router, cfg, a, context.Background()).Code)
	select {
	case v := <-entered:
		t.Fatalf("unexpected repeat attempt %s", v.RunID)
	case <-time.After(30 * time.Millisecond):
	}
}
