package handlers

import (
	"context"
	"github.com/gateixeira/live-actions/internal/database"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func providerFixture(t *testing.T, canary string, proof bool) *ciFixture {
	router, cfg := setupWebhookTest()
	w, r, e := database.InitDB(filepath.Join(t.TempDir(), "ci-provider.db"))
	require.NoError(t, e)
	db := database.NewDBWrapper(w, r)
	f := &ciFixture{router: router, cfg: cfg, db: db, w: w, r: r, calls: make(chan CICompletionCandidate, 8), proofs: make(chan CICompletionOrigin, 8), at: time.Now().UTC().Truncate(time.Second)}
	opts := CICompletionOptions{Owner: "owner", ActivatedAt: f.at.Add(-time.Minute), RequireProviderReceipt: true, CanaryRepositoryID: canary, ProveLiveDelivery: func(ctx context.Context, o CICompletionOrigin) bool {
		f.proofs <- o
		var outcome string
		var effect int
		e := r.QueryRowContext(ctx, "SELECT outcome,native_effect_committed FROM webhook_admission_receipts WHERE delivery_id=?", o.DeliveryID).Scan(&outcome, &effect)
		return proof && e == nil && outcome == "processed" && effect == 1
	}, Deliver: func(_ context.Context, c CICompletionCandidate) error { f.calls <- c; return nil }}
	d, e := newCICompletionDispatcher(opts, time.Now)
	require.NoError(t, e)
	h := newWebhookHandler(cfg, db, nil, nil)
	h.ciCompletion = d
	f.h = h
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())
	t.Cleanup(func() {
		h.Shutdown()
		select {
		case <-d.done:
		case <-time.After(2 * time.Second):
			t.Error("dispatcher did not stop")
		}
		db.StopExternalQueries()
		w.Close()
		r.Close()
	})
	return f
}
func (f *ciFixture) sendReceipt(t *testing.T, e admissionFixture, hooks ...string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(e.payload))
	req.Header.Set(GitHubSignatureHeader, signPayload(f.cfg.Vars.WebhookSecret, []byte(e.payload)))
	req.Header.Set(GitHubEventHeader, e.eventType)
	req.Header.Set(GitHubDeliveryHeader, e.delivery)
	for _, h := range hooks {
		req.Header.Add("X-GitHub-Hook-ID", h)
	}
	w := httptest.NewRecorder()
	f.router.ServeHTTP(w, req)
	return w
}
func TestProviderReceiptOnlyNewAuthenticatedAttemptAfterCommittedNativeEffect(t *testing.T) {
	f := providerFixture(t, "", true)
	e := ciTestEvent(42, 1, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "completed", "completed", "success", f.at)
	ack := f.sendReceipt(t, e, "1234")
	require.Equal(t, http.StatusAccepted, ack.Code)
	// Result captures headers committed on the wire; Header() remains mutable after WriteHeader.
	nonce := ack.Result().Header.Get(CIReceiptHeader)
	require.Len(t, nonce, 43)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	select {
	case o := <-f.proofs:
		require.Equal(t, nonce, o.ReceiptNonce)
		require.Equal(t, "1234", o.HookID)
		require.Equal(t, e.delivery, o.DeliveryID)
	case <-time.After(5 * time.Second):
		t.Fatal("no provider proof after response and durable effect")
	}
	select {
	case c := <-f.calls:
		require.Equal(t, "42", c.RunID)
	case <-time.After(time.Second):
		t.Fatal("no synthetic sink")
	}
	dup := f.sendReceipt(t, e, "1234")
	require.Equal(t, http.StatusOK, dup.Code)
	require.Empty(t, dup.Result().Header.Get(CIReceiptHeader))
	f.noNotify(t)
}
func TestProviderReceiptMissingOrAmbiguousHookAndRecoveryNoSignal(t *testing.T) {
	f := providerFixture(t, "", true)
	for i, hooks := range [][]string{nil, {"1", "2"}, {"1/bad"}} {
		e := ciTestEvent(int64(90+i), 1, "no-provider-"+string(rune('a'+i)), "completed", "completed", "success", f.at)
		ack := f.sendReceipt(t, e, hooks...)
		require.Equal(t, http.StatusAccepted, ack.Code)
		require.Empty(t, ack.Result().Header.Get(CIReceiptHeader))
		f.apply(t, e.delivery)
		f.receipt(t, e.delivery, "processed", 1)
		f.noNotify(t)
	}
	f.h.SetCICompletionRecoveryMode(true)
	e := ciTestEvent(99, 1, "recovery-provider", "completed", "completed", "success", f.at)
	ack := f.sendReceipt(t, e, "1234")
	require.Equal(t, http.StatusAccepted, ack.Code)
	require.Empty(t, ack.Result().Header.Get(CIReceiptHeader))
	f.h.SetCICompletionRecoveryMode(false)
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	f.noNotify(t)
}
func TestProviderCanaryOneTargetAndRefusedProofNeverDelivers(t *testing.T) {
	f := providerFixture(t, "9223372036854775807", false)
	reservedBefore := ciObservationValue(t, "attest", "reserved")
	refusedBefore := ciObservationValue(t, "attest", "proof_refused")
	e := ciTestEvent(88, 1, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "completed", "completed", "failure", f.at)
	ack := f.sendReceipt(t, e, "1234")
	require.NotEmpty(t, ack.Result().Header.Get(CIReceiptHeader))
	require.Equal(t, reservedBefore+1, ciObservationValue(t, "attest", "reserved"))
	f.apply(t, e.delivery)
	select {
	case <-f.proofs:
	case <-time.After(5 * time.Second):
		t.Fatal("missing proof canary")
	}
	select {
	case <-f.calls:
		t.Fatal("refused proof delivered")
	case <-time.After(20 * time.Millisecond):
	}
	require.Eventually(t, func() bool {
		v, e := readCIObservation("attest", "proof_refused")
		return e == nil && v == refusedBefore+1
	}, time.Second, time.Millisecond)
	next := ciTestEvent(89, 1, "aaaaaaaa-bbbb-cccc-dddd-ffffffffffff", "completed", "completed", "success", f.at)
	ack = f.sendReceipt(t, next, "1234")
	require.Equal(t, http.StatusAccepted, ack.Code)
	require.Empty(t, ack.Result().Header.Get(CIReceiptHeader))
	f.apply(t, next.delivery)
	f.noNotify(t)
}
func TestProviderDefaultOffDoesNotReturnReceiptHeader(t *testing.T) {
	f := newCIFixture(t)
	e := ciTestEvent(87, 1, "live-default", "completed", "completed", "success", f.at)
	ack := f.sendReceipt(t, e, "1234")
	require.Equal(t, http.StatusAccepted, ack.Code)
	require.Empty(t, ack.Result().Header.Get(CIReceiptHeader))
}

func TestProviderCanaryActualReceiptProofObservationIsNotDeviceDelivery(t *testing.T) {
	f := providerFixture(t, "9223372036854775807", true)
	proved := ciObservationValue(t, "attest", "attestation_proved")
	acknowledged := ciObservationValue(t, "attest", "handoff_acknowledged")
	reserved := ciObservationValue(t, "attest", "reserved")
	e := ciTestEvent(91, 1, "aaaaaaaa-bbbb-cccc-dddd-111111111111", "completed", "completed", "success", f.at)
	ack := f.sendReceipt(t, e, "1234")
	require.NotEmpty(t, ack.Result().Header.Get(CIReceiptHeader))
	require.Equal(t, reserved+1, ciObservationValue(t, "attest", "reserved"))
	f.apply(t, e.delivery)
	f.receipt(t, e.delivery, "processed", 1)
	// Fixture sink is in-memory; the actual configured attest sink is no-op.
	select {
	case o := <-f.proofs:
		require.Equal(t, e.delivery, o.DeliveryID)
	case <-time.After(5 * time.Second):
		t.Fatal("missing canary proof")
	}
	select {
	case c := <-f.calls:
		require.Equal(t, "91", c.RunID)
	case <-time.After(time.Second):
		t.Fatal("missing in-memory completion")
	}
	require.Eventually(t, func() bool {
		v, e := readCIObservation("attest", "attestation_proved")
		return e == nil && v == proved+1
	}, time.Second, time.Millisecond)
	require.Equal(t, acknowledged, ciObservationValue(t, "attest", "handoff_acknowledged"))
	next := ciTestEvent(92, 1, "aaaaaaaa-bbbb-cccc-dddd-222222222222", "completed", "completed", "success", f.at)
	ack = f.sendReceipt(t, next, "1234")
	require.Empty(t, ack.Result().Header.Get(CIReceiptHeader))
	f.apply(t, next.delivery)
	f.receipt(t, next.delivery, "processed", 1)
	f.noNotify(t)
	require.Equal(t, reserved+1, ciObservationValue(t, "attest", "reserved"))
}
