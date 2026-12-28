package handlers

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/stretchr/testify/require"
)

const nativeTestRepoID = "9223372036854775807"

func nativeGUID(n int) string {
	return fmt.Sprintf("aaaaaaaa-bbbb-cccc-dddd-%012d", n)
}

func nativeReceiptFixture(t *testing.T, canary string, expected map[string]string) *ciFixture {
	t.Helper()
	return nativeReceiptFixtureWithActivation(t, canary, expected, time.Minute)
}

func nativeReceiptFixtureWithActivation(t *testing.T, canary string, expected map[string]string, activationAge time.Duration) *ciFixture {
	t.Helper()
	router, cfg := setupWebhookTest()
	w, r, err := database.InitDB(filepath.Join(t.TempDir(), "native-ci.db"))
	require.NoError(t, err)
	db := database.NewDBWrapper(w, r)
	f := &ciFixture{router: router, cfg: cfg, db: db, w: w, r: r, calls: make(chan CICompletionCandidate, 16), proofs: make(chan CICompletionOrigin, 16), at: time.Now().UTC().Truncate(time.Second)}
	opts := CICompletionOptions{Owner: "owner", ActivatedAt: f.at.Add(-activationAge), NativeReceiptOnly: true, CanaryRepositoryID: canary}
	if canary == "" {
		opts.Deliver = func(ctx context.Context, c CICompletionCandidate) error {
			// A rejected candidate still represents an attempted handoff.
			// Fail the fixture even if nothing reaches its success channel.
			failAttempt := func(reason string) error {
				t.Error(reason)
				return fmt.Errorf("%s", reason)
			}
			id := expected[c.RunID+"/"+c.Attempt]
			var outcome string
			var effect int
			if id == "" {
				return failAttempt("unexpected fixture candidate")
			}
			if err := r.QueryRowContext(ctx, "SELECT outcome,native_effect_committed FROM webhook_admission_receipts WHERE delivery_id=?", id).Scan(&outcome, &effect); err != nil || outcome != "processed" || effect != 1 {
				return failAttempt("sink started before exact final receipt")
			}
			// Native handoff must have enough bounded time to serve the
			// receiver's existing membership lookup, unlike legacy test adapter.
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) <= 8*time.Second || time.Until(deadline) > ciCompletionNativeBudget {
				return failAttempt("invalid native handoff budget")
			}
			f.calls <- c
			return nil
		}
	}
	d, err := newCICompletionDispatcher(opts, time.Now)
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
			t.Error("native dispatcher did not exit")
		}
		db.StopExternalQueries()
		_ = w.Close()
		_ = r.Close()
	})
	return f
}

func nativeHTTP(t *testing.T, f *ciFixture, e admissionFixture, code int) {
	t.Helper()
	ack := f.sendReceipt(t, e)
	require.Equal(t, code, ack.Code)
	require.Empty(t, ack.Result().Header.Get(CIReceiptHeader))
}

func nativeHTTPWithDuplicateHeader(t *testing.T, f *ciFixture, e admissionFixture, header string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(e.payload))
	req.Header.Set(GitHubSignatureHeader, signPayload(f.cfg.Vars.WebhookSecret, []byte(e.payload)))
	req.Header.Set(GitHubEventHeader, e.eventType)
	req.Header.Set(GitHubDeliveryHeader, e.delivery)
	req.Header.Add(header, req.Header.Get(header))
	w := httptest.NewRecorder()
	f.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusAccepted, w.Code)
	require.Empty(t, w.Result().Header.Get(CIReceiptHeader))
}

func nativeDelivered(t *testing.T, f *ciFixture, run, attempt string) {
	t.Helper()
	select {
	case c := <-f.calls:
		require.Equal(t, run, c.RunID)
		require.Equal(t, attempt, c.Attempt)
		require.Equal(t, nativeTestRepoID, c.RepositoryID)
		require.Equal(t, "owner/fixture", c.Repository)
	case <-time.After(time.Second):
		t.Fatal("missing native receipt-gated candidate")
	}
}

func TestNativeReceiptFirstAdmittedCompletionNoProviderAndExactlyOncePerAttempt(t *testing.T) {
	f := nativeReceiptFixture(t, "", map[string]string{"9007199254740993/1": nativeGUID(1), "9007199254740993/2": nativeGUID(3)})
	e := ciTestEvent(9007199254740993, 1, nativeGUID(1), "completed", "completed", "success", f.at)
	nativeHTTP(t, f, e, http.StatusAccepted)
	f.noNotify(t) // before actual terminal commit and receipt, no candidate
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	nativeDelivered(t, f, "9007199254740993", "1")
	nativeHTTP(t, f, e, http.StatusOK) // exact processed receipt
	f.noNotify(t)
	dup := e
	dup.delivery = nativeGUID(2)
	nativeHTTP(t, f, dup, http.StatusAccepted) // fresh GUID, same authentic run/attempt
	f.apply(t, dup.delivery)
	f.receipt(t, dup.delivery, "processed", 0)
	f.noNotify(t)
	rerun := ciTestEvent(9007199254740993, 2, nativeGUID(3), "completed", "completed", "failure", f.at)
	nativeHTTP(t, f, rerun, http.StatusAccepted)
	f.apply(t, rerun.delivery)
	f.receipt(t, rerun.delivery, "processed", 1)
	nativeDelivered(t, f, "9007199254740993", "2")
	stale := e
	stale.delivery = nativeGUID(4)
	nativeHTTP(t, f, stale, http.StatusAccepted)
	f.apply(t, stale.delivery)
	f.receipt(t, stale.delivery, "processed", 0)
	f.noNotify(t)
}

func TestNativeReceiptSuppressionRetainsOrdinaryIntake(t *testing.T) {
	f := nativeReceiptFixture(t, "", map[string]string{})
	tests := []struct {
		name           string
		e              admissionFixture
		malformedDelta float64
	}{
		{"old-completion", ciTestEvent(10, 1, nativeGUID(10), "completed", "completed", "success", f.at.Add(-6*time.Minute)), 0},
		{"nonterminal", ciTestEvent(11, 1, nativeGUID(11), "in_progress", "in_progress", "", f.at), 0},
		{"malformed-delivery", ciTestEvent(12, 1, "not-a-canonical-guid", "completed", "completed", "success", f.at), 1},
		{"old-malformed-not-observed", ciTestEvent(18, 1, "old-malformed", "completed", "completed", "success", f.at.Add(-6*time.Minute)), 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			malformed := ciObservationValue(t, "native_enabled", "malformed_delivery")
			ambiguous := ciObservationValue(t, "native_enabled", "ambiguous_headers")
			reserved := ciObservationValue(t, "native_enabled", "reserved")
			nativeHTTP(t, f, tc.e, http.StatusAccepted)
			f.apply(t, tc.e.delivery)
			f.receipt(t, tc.e.delivery, "processed", 1)
			f.noNotify(t)
			require.Equal(t, malformed+tc.malformedDelta, ciObservationValue(t, "native_enabled", "malformed_delivery"))
			require.Equal(t, ambiguous, ciObservationValue(t, "native_enabled", "ambiguous_headers"))
			require.Equal(t, reserved, ciObservationValue(t, "native_enabled", "reserved"))
		})
	}
	// The parent also runs when a developer selects only one subtest.
	// Establish a fresh baseline, independent of which subtests executed.
	malformed := ciObservationValue(t, "native_enabled", "malformed_delivery")
	ambiguous := ciObservationValue(t, "native_enabled", "ambiguous_headers")
	reserved := ciObservationValue(t, "native_enabled", "reserved")
	// Recovery admission receives ordinary native processing, no alert even
	// after pause is lifted before first processing.
	f.h.SetCICompletionRecoveryMode(true)
	e := ciTestEvent(13, 1, nativeGUID(13), "completed", "completed", "success", f.at)
	nativeHTTP(t, f, e, http.StatusAccepted)
	f.h.SetCICompletionRecoveryMode(false)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	f.noNotify(t)
	// Direct/relay path must not acquire the HMAC-only marker.
	e = ciTestEvent(14, 1, nativeGUID(14), "completed", "completed", "success", f.at)
	require.Equal(t, http.StatusAccepted, f.h.Ingest(context.Background(), e.eventType, e.delivery, []byte(e.payload)).Status)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	f.noNotify(t)
	// Header ambiguity suppresses optional marker but leaves native intake.
	for i, header := range []string{GitHubDeliveryHeader, GitHubEventHeader} {
		before := ciObservationValue(t, "native_enabled", "ambiguous_headers")
		e = ciTestEvent(int64(15+i), 1, nativeGUID(15+i), "completed", "completed", "success", f.at)
		nativeHTTPWithDuplicateHeader(t, f, e, header)
		f.apply(t, e.delivery)
		f.receipt(t, e.delivery, "processed", 1)
		f.noNotify(t)
		require.Equal(t, before+1, ciObservationValue(t, "native_enabled", "ambiguous_headers"))
	}
	nonterminal := ciTestEvent(19, 1, nativeGUID(19), "in_progress", "in_progress", "", f.at)
	nativeHTTPWithDuplicateHeader(t, f, nonterminal, GitHubEventHeader)
	f.apply(t, nonterminal.delivery)
	f.receipt(t, nonterminal.delivery, "processed", 1)
	f.noNotify(t)
	require.Equal(t, ambiguous+2, ciObservationValue(t, "native_enabled", "ambiguous_headers"))
	require.Equal(t, malformed, ciObservationValue(t, "native_enabled", "malformed_delivery"))
	require.Equal(t, reserved, ciObservationValue(t, "native_enabled", "reserved"))
	// Unsigned HTTP request has neither durable receipt nor candidate.
	e = ciTestEvent(17, 1, nativeGUID(17), "completed", "completed", "success", f.at)
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(e.payload))
	req.Header.Set(GitHubEventHeader, e.eventType)
	req.Header.Set(GitHubDeliveryHeader, e.delivery)
	w := httptest.NewRecorder()
	f.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusUnauthorized, w.Code)
	var count int
	require.NoError(t, f.r.QueryRow("SELECT COUNT(*) FROM webhook_admission_receipts WHERE delivery_id=?", e.delivery).Scan(&count))
	require.Zero(t, count)
	f.noNotify(t)
	require.Equal(t, ambiguous+2, ciObservationValue(t, "native_enabled", "ambiguous_headers"))
	require.Equal(t, malformed, ciObservationValue(t, "native_enabled", "malformed_delivery"))
}

func TestNativeExcessClockLeadObservationDoesNotReserveOrNotify(t *testing.T) {
	f := nativeReceiptFixtureWithActivation(t, "", map[string]string{}, 10*time.Minute)
	// Keep the expired fixture inside activation so it is refused by expiry,
	// rather than by an earlier activation check.
	expiredCompletion := f.at.Add(-6 * time.Minute)
	activated := f.h.ciCompletion.options.ActivatedAt
	require.True(t, ciClockInActivationWindow(expiredCompletion, f.at, activated, f.at))
	require.False(t, f.at.Before(expiredCompletion.Add(ciCompletionAge)))
	expired := ciTestEvent(93, 1, nativeGUID(93), "completed", "completed", "success", expiredCompletion)
	candidate, projection := ciCompletionProjection([]byte(expired.payload), "owner", activated, f.at, f.at, CIClockNativeReceipt)
	require.Equal(t, ciProjectionRejected, projection)
	require.Equal(t, CICompletionCandidate{RepositoryID: nativeTestRepoID}, candidate)
	lead := "provider_clock_lead_exceeded"
	reserved := ciObservationValue(t, "native_enabled", "reserved")
	future := f.at.Add(time.Minute)
	for _, tc := range []struct {
		name  string
		e     admissionFixture
		delta float64
	}{
		{"valid completion exceeds lead", ciTestEvent(90, 1, nativeGUID(90), "completed", "completed", "success", future), 1},
		{"nonterminal", ciTestEvent(91, 1, nativeGUID(91), "in_progress", "in_progress", "", future), 0},
		{"malformed delivery", ciTestEvent(92, 1, "not-canonical-guid", "completed", "completed", "success", future), 0},
		{"expired", expired, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := ciObservationValue(t, "native_enabled", lead)
			nativeHTTP(t, f, tc.e, http.StatusAccepted)
			f.apply(t, tc.e.delivery)
			f.receipt(t, tc.e.delivery, "processed", 1)
			f.noNotify(t)
			require.Equal(t, base+tc.delta, ciObservationValue(t, "native_enabled", lead))
			require.Equal(t, reserved, ciObservationValue(t, "native_enabled", "reserved"))
		})
	}
	// The parent may execute only an independently selected subtest.
	before := ciObservationValue(t, "native_enabled", lead)
	e := ciTestEvent(94, 1, nativeGUID(94), "completed", "completed", "success", future)
	nativeHTTPWithDuplicateHeader(t, f, e, GitHubEventHeader)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	f.noNotify(t)
	require.Equal(t, before, ciObservationValue(t, "native_enabled", lead))
	e = ciTestEvent(95, 1, nativeGUID(95), "completed", "completed", "success", future)
	f.h.SetCICompletionRecoveryMode(true)
	nativeHTTP(t, f, e, http.StatusAccepted)
	f.h.SetCICompletionRecoveryMode(false)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	f.noNotify(t)
	require.Equal(t, before, ciObservationValue(t, "native_enabled", lead))
	e = ciTestEvent(96, 1, nativeGUID(96), "completed", "completed", "success", future)
	require.Equal(t, http.StatusAccepted, f.h.Ingest(context.Background(), e.eventType, e.delivery, []byte(e.payload)).Status)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	f.noNotify(t)
	require.Equal(t, before, ciObservationValue(t, "native_enabled", lead))
	e = ciTestEvent(101, 1, nativeGUID(101), "completed", "completed", "success", future)
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(e.payload))
	req.Header.Set(GitHubEventHeader, e.eventType)
	req.Header.Set(GitHubDeliveryHeader, e.delivery)
	w := httptest.NewRecorder()
	f.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusUnauthorized, w.Code)
	var count int
	require.NoError(t, f.r.QueryRow("SELECT COUNT(*) FROM webhook_admission_receipts WHERE delivery_id=?", e.delivery).Scan(&count))
	require.Zero(t, count)
	f.noNotify(t)
	require.Equal(t, before, ciObservationValue(t, "native_enabled", lead))
	require.Equal(t, reserved, ciObservationValue(t, "native_enabled", "reserved"))
}

func TestNativeCanaryExcessClockLeadDoesNotConsumeOrObserveWrongTarget(t *testing.T) {
	f := nativeReceiptFixture(t, nativeTestRepoID, nil)
	lead := "provider_clock_lead_exceeded"
	before := ciObservationValue(t, "native_attest", lead)
	reserved := ciObservationValue(t, "native_attest", "reserved")
	validated := ciObservationValue(t, "native_attest", "native_receipt_validated")
	other := ciTestEvent(97, 1, nativeGUID(97), "completed", "completed", "success", f.at.Add(time.Minute))
	other.payload = strings.ReplaceAll(other.payload, nativeTestRepoID, "123")
	nativeHTTP(t, f, other, http.StatusAccepted)
	f.apply(t, other.delivery)
	f.receipt(t, other.delivery, "processed", 1)
	require.Equal(t, before, ciObservationValue(t, "native_attest", lead))
	e := ciTestEvent(98, 1, nativeGUID(98), "completed", "completed", "success", f.at.Add(time.Minute))
	nativeHTTP(t, f, e, http.StatusAccepted)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	require.Equal(t, before+1, ciObservationValue(t, "native_attest", lead))
	require.Equal(t, reserved, ciObservationValue(t, "native_attest", "reserved"))
	e = ciTestEvent(99, 1, nativeGUID(99), "completed", "completed", "success", f.at)
	nativeHTTP(t, f, e, http.StatusAccepted)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	require.Eventually(t, func() bool {
		v, err := readCIObservation("native_attest", "native_receipt_validated")
		return err == nil && v == validated+1
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, reserved+1, ciObservationValue(t, "native_attest", "reserved"))
	e = ciTestEvent(100, 1, nativeGUID(100), "completed", "completed", "success", f.at.Add(time.Minute))
	nativeHTTP(t, f, e, http.StatusAccepted)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	require.Equal(t, before+1, ciObservationValue(t, "native_attest", lead))
	require.Equal(t, reserved+1, ciObservationValue(t, "native_attest", "reserved"))
	f.noNotify(t)
}

func TestNativeReceiptCanaryHasNoSinkOneTargetOneReservation(t *testing.T) {
	f := nativeReceiptFixture(t, nativeTestRepoID, nil)
	reserved := ciObservationValue(t, "native_attest", "reserved")
	validated := ciObservationValue(t, "native_attest", "native_receipt_validated")
	provider := ciObservationValue(t, "attest", "attestation_proved")
	ack := ciObservationValue(t, "native_attest", "handoff_acknowledged")
	malformed := ciObservationValue(t, "native_attest", "malformed_delivery")
	ambiguous := ciObservationValue(t, "native_attest", "ambiguous_headers")
	other := ciTestEvent(20, 1, "other-malformed", "completed", "completed", "success", f.at)
	other.payload = strings.ReplaceAll(other.payload, nativeTestRepoID, "123")
	nativeHTTP(t, f, other, http.StatusAccepted)
	f.apply(t, other.delivery)
	f.receipt(t, other.delivery, "processed", 1)
	require.Equal(t, reserved, ciObservationValue(t, "native_attest", "reserved"))
	require.Equal(t, malformed, ciObservationValue(t, "native_attest", "malformed_delivery"))
	bad := ciTestEvent(23, 1, "target-malformed", "completed", "completed", "success", f.at)
	nativeHTTP(t, f, bad, http.StatusAccepted)
	f.apply(t, bad.delivery)
	f.receipt(t, bad.delivery, "processed", 1)
	require.Equal(t, malformed+1, ciObservationValue(t, "native_attest", "malformed_delivery"))
	require.Equal(t, reserved, ciObservationValue(t, "native_attest", "reserved"))
	bad = ciTestEvent(24, 1, nativeGUID(24), "completed", "completed", "success", f.at)
	nativeHTTPWithDuplicateHeader(t, f, bad, GitHubDeliveryHeader)
	f.apply(t, bad.delivery)
	f.receipt(t, bad.delivery, "processed", 1)
	require.Equal(t, ambiguous+1, ciObservationValue(t, "native_attest", "ambiguous_headers"))
	require.Equal(t, reserved, ciObservationValue(t, "native_attest", "reserved"))
	e := ciTestEvent(21, 1, nativeGUID(21), "completed", "completed", "success", f.at)
	nativeHTTP(t, f, e, http.StatusAccepted)
	require.Equal(t, reserved+1, ciObservationValue(t, "native_attest", "reserved"))
	require.Equal(t, validated, ciObservationValue(t, "native_attest", "native_receipt_validated"))
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	require.Eventually(t, func() bool {
		v, err := readCIObservation("native_attest", "native_receipt_validated")
		return err == nil && v == validated+1
	}, time.Second, time.Millisecond)
	next := ciTestEvent(22, 1, nativeGUID(22), "completed", "completed", "success", f.at)
	nativeHTTP(t, f, next, http.StatusAccepted)
	f.apply(t, next.delivery)
	f.receipt(t, next.delivery, "processed", 1)
	f.noNotify(t)
	require.Equal(t, reserved+1, ciObservationValue(t, "native_attest", "reserved"))
	require.Equal(t, validated+1, ciObservationValue(t, "native_attest", "native_receipt_validated"))
	require.Equal(t, provider, ciObservationValue(t, "attest", "attestation_proved"))
	require.Equal(t, ack, ciObservationValue(t, "native_attest", "handoff_acknowledged"))
}

func TestNativeReceiptModeRejectsMixedPolicyAndCanarySink(t *testing.T) {
	base := CICompletionOptions{Owner: "owner", ActivatedAt: time.Now().Add(-time.Minute), NativeReceiptOnly: true, CanaryRepositoryID: nativeTestRepoID}
	mixed := base
	mixed.RequireProviderReceipt = true
	_, err := newCICompletionDispatcher(mixed, time.Now)
	require.Error(t, err)
	mixed = base
	mixed.ProveLiveDelivery = func(context.Context, CICompletionOrigin) bool { return true }
	_, err = newCICompletionDispatcher(mixed, time.Now)
	require.Error(t, err)
	mixed = base
	mixed.Deliver = func(context.Context, CICompletionCandidate) error { return nil }
	_, err = newCICompletionDispatcher(mixed, time.Now)
	require.Error(t, err)
	mixed = base
	mixed.CanaryRepositoryID = ""
	_, err = newCICompletionDispatcher(mixed, time.Now)
	require.Error(t, err, "enabled requires sink")
}

func TestNativeReceiptFailureNeverResurrectsButFreshFirstAdmissionMayNotify(t *testing.T) {
	f := nativeReceiptFixture(t, "", map[string]string{"204/1": nativeGUID(204)})
	nativeError := ciObservationValue(t, "native_enabled", "native_error")
	receiptError := ciObservationValue(t, "native_enabled", "receipt_error")
	e := ciTestEvent(201, 1, nativeGUID(201), "completed", "completed", "success", f.at)
	nativeHTTP(t, f, e, http.StatusAccepted)
	stored := f.pending(t, e.delivery)
	_, err := f.w.Exec("CREATE TRIGGER fail_native BEFORE INSERT ON workflow_runs WHEN NEW.id=201 BEGIN SELECT RAISE(ABORT,'fixture'); END")
	require.NoError(t, err)
	require.Error(t, f.h.processOrderedEventContext(context.Background(), stored))
	f.receipt(t, e.delivery, "pending", 0)
	require.Equal(t, nativeError+1, ciObservationValue(t, "native_enabled", "native_error"))
	f.noNotify(t)
	_, err = f.w.Exec("DROP TRIGGER fail_native")
	require.NoError(t, err)
	require.NoError(t, f.h.processOrderedEventContext(context.Background(), stored))
	f.receipt(t, e.delivery, "processed", 1)
	f.noNotify(t)
	e = ciTestEvent(202, 1, nativeGUID(202), "completed", "completed", "success", f.at)
	nativeHTTP(t, f, e, http.StatusAccepted)
	stored = f.pending(t, e.delivery)
	_, err = f.w.Exec(fmt.Sprintf("CREATE TRIGGER fail_final BEFORE UPDATE OF outcome ON webhook_admission_receipts WHEN NEW.delivery_id='%s' AND NEW.outcome='processed' BEGIN SELECT RAISE(ABORT,'fixture'); END", e.delivery))
	require.NoError(t, err)
	require.Error(t, f.h.processOrderedEventContext(context.Background(), stored))
	f.receipt(t, e.delivery, "pending", 1)
	require.Equal(t, receiptError+1, ciObservationValue(t, "native_enabled", "receipt_error"))
	f.noNotify(t)
	_, err = f.w.Exec("DROP TRIGGER fail_final")
	require.NoError(t, err)
	require.NoError(t, f.h.processOrderedEventContext(context.Background(), stored))
	f.receipt(t, e.delivery, "processed", 1)
	f.noNotify(t)
	// A preexisting pending receipt cannot gain authority from a later signed
	// HTTP delivery of the same admission ID.
	e = ciTestEvent(203, 1, nativeGUID(203), "completed", "completed", "success", f.at)
	require.Equal(t, http.StatusAccepted, f.h.Ingest(context.Background(), e.eventType, e.delivery, []byte(e.payload)).Status)
	nativeHTTP(t, f, e, http.StatusAccepted)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	f.noNotify(t)
	// Explicit normal-policy tradeoff: a failed admission left no durable
	// receipt. A fresh, authentic first successful admission can notify once,
	// regardless of provider redelivery status. This is not original proof.
	e = ciTestEvent(204, 1, nativeGUID(204), "completed", "completed", "success", f.at)
	_, err = f.w.Exec(fmt.Sprintf("CREATE TRIGGER fail_admit BEFORE INSERT ON webhook_admission_receipts WHEN NEW.delivery_id='%s' BEGIN SELECT RAISE(ABORT,'fixture'); END", e.delivery))
	require.NoError(t, err)
	nativeHTTP(t, f, e, http.StatusServiceUnavailable)
	f.noNotify(t)
	_, err = f.w.Exec("DROP TRIGGER fail_admit")
	require.NoError(t, err)
	nativeHTTP(t, f, e, http.StatusAccepted)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	nativeDelivered(t, f, "204", "1")
	nativeHTTP(t, f, e, http.StatusOK)
	f.noNotify(t)
}

func TestNativeReceiptCanaryInconclusiveDoesNotAutomaticallyRepeat(t *testing.T) {
	f := nativeReceiptFixture(t, nativeTestRepoID, nil)
	reserved := ciObservationValue(t, "native_attest", "reserved")
	failed := ciObservationValue(t, "native_attest", "admission_failed")
	validated := ciObservationValue(t, "native_attest", "native_receipt_validated")
	e := ciTestEvent(205, 1, nativeGUID(205), "completed", "completed", "success", f.at)
	_, err := f.w.Exec(fmt.Sprintf("CREATE TRIGGER fail_canary BEFORE INSERT ON webhook_admission_receipts WHEN NEW.delivery_id='%s' BEGIN SELECT RAISE(ABORT,'fixture'); END", e.delivery))
	require.NoError(t, err)
	nativeHTTP(t, f, e, http.StatusServiceUnavailable)
	require.Equal(t, reserved+1, ciObservationValue(t, "native_attest", "reserved"))
	require.Equal(t, failed+1, ciObservationValue(t, "native_attest", "admission_failed"))
	_, err = f.w.Exec("DROP TRIGGER fail_canary")
	require.NoError(t, err)
	nativeHTTP(t, f, e, http.StatusAccepted)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	next := ciTestEvent(206, 1, nativeGUID(206), "completed", "completed", "success", f.at)
	nativeHTTP(t, f, next, http.StatusAccepted)
	f.apply(t, next.delivery)
	f.receipt(t, next.delivery, "processed", 1)
	f.noNotify(t)
	require.Equal(t, reserved+1, ciObservationValue(t, "native_attest", "reserved"))
	require.Equal(t, validated, ciObservationValue(t, "native_attest", "native_receipt_validated"))
}
