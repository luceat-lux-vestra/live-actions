//go:build linux || (darwin && !ios)

package ciattest

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/x509"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/handlers"
	"github.com/gateixeira/live-actions/internal/config"
	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gateixeira/live-actions/pkg/metrics"
	"github.com/gin-gonic/gin"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func nativeConfig(t *testing.T, dir string, cfg sourceConfig) string {
	t.Helper()
	path := filepath.Join(dir, "config.json")
	raw, err := json.Marshal(cfg)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0600))
	return path
}

func TestNativeOptionsNoProviderCredentialAndCanaryNoSink(t *testing.T) {
	dir := privateTestDirectory(t)
	now := time.Now().UTC()
	base := sourceConfig{Mode: "native-attest", Owner: "owner", ActivatedAt: now.Add(-time.Minute).Format(time.RFC3339Nano), CanaryRepositoryID: "123"}
	path := nativeConfig(t, dir, base)
	o, err := LoadOptions(path, time.Now, func(bool) { t.Fatal("provider proof callback in native mode") })
	require.NoError(t, err)
	require.True(t, o.NativeReceiptOnly)
	require.False(t, o.RequireProviderReceipt)
	require.Nil(t, o.ProveLiveDelivery)
	require.Nil(t, o.Deliver)
	require.Equal(t, "123", o.CanaryRepositoryID)
	for _, tc := range []struct {
		name   string
		change func(*sourceConfig)
	}{
		{"webhook credential", func(c *sourceConfig) { c.WebhookTokenFile = filepath.Join(dir, "must-not-be-read") }},
		{"webhook endpoint", func(c *sourceConfig) { c.WebhookURL = webhook }},
		{"signer", func(c *sourceConfig) { c.SigningKeyFile = filepath.Join(dir, "key") }},
		{"socket", func(c *sourceConfig) { c.SocketPath = filepath.Join(dir, "ep-ci.sock") }},
		{"audience", func(c *sourceConfig) { c.Audience = "https://ep.example.test" }},
		{"unknown mode", func(c *sourceConfig) { c.Mode = "native" }},
		{"wrong owner", func(c *sourceConfig) { c.Owner = "owner/other" }},
		{"noncanonical repo", func(c *sourceConfig) { c.CanaryRepositoryID = "0123" }},
		{"future activation", func(c *sourceConfig) { c.ActivatedAt = now.Add(time.Hour).Format(time.RFC3339Nano) }},
		{"enabled no signer", func(c *sourceConfig) { c.Mode = "native-enabled"; c.CanaryRepositoryID = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := base
			tc.change(&c)
			_, err := LoadOptions(nativeConfig(t, dir, c), time.Now, nil)
			require.ErrorIs(t, err, senderDenied)
		})
	}
}

func TestNativeEnabledActualHMACFinalReceiptAndSignedPrivateHandoff(t *testing.T) {
	for _, tc := range []struct {
		name           string
		providerOffset time.Duration
		wantHandoff    bool
	}{
		{"ordinary", -time.Second, true},
		{"bounded provider clock ahead", 2 * time.Second, true},
		{"over bound no notification", 10 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testNativeHMACFinalReceiptAndSignedPrivateHandoff(t, tc.providerOffset, tc.wantHandoff)
		})
	}
}

func testNativeHMACFinalReceiptAndSignedPrivateHandoff(t *testing.T, providerOffset time.Duration, wantHandoff bool) {
	t.Helper()
	dir := privateTestDirectory(t)
	now := time.Now().UTC().Truncate(time.Second)
	pub, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	keyPath := filepath.Join(dir, "key")
	require.NoError(t, os.WriteFile(keyPath, []byte(base64.RawURLEncoding.EncodeToString(der)), 0600))
	socketPath := filepath.Join(dir, "ep-ci.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	require.NoError(t, err)
	defer listener.Close()
	require.NoError(t, os.Chmod(socketPath, 0600))
	source := sourceConfig{Mode: "native-enabled", Owner: "owner", ActivatedAt: now.Add(-time.Minute).Format(time.RFC3339Nano), Audience: "https://ep.example.test", SigningKeyFile: keyPath, SocketPath: socketPath}
	path := nativeConfig(t, dir, source)
	opts, err := LoadOptions(path, time.Now, func(bool) { t.Error("provider callback invoked") })
	require.NoError(t, err)
	require.True(t, opts.NativeReceiptOnly)
	require.False(t, opts.RequireProviderReceipt)
	require.Nil(t, opts.ProveLiveDelivery)
	require.NotNil(t, opts.Deliver)
	// Native normal must reject the old provider fields, even when they point
	// to locally provisioned token files; no fallback.
	withToken := source
	withToken.WebhookTokenFile = filepath.Join(dir, "must-not-be-read")
	_, err = LoadOptions(nativeConfig(t, dir, withToken), time.Now, nil)
	require.ErrorIs(t, err, senderDenied)
	require.NoError(t, os.Chmod(keyPath, 0644))
	_, err = LoadOptions(nativeConfig(t, dir, source), time.Now, nil)
	require.ErrorIs(t, err, senderDenied)
	require.NoError(t, os.Chmod(keyPath, 0600))
	logger.InitLogger("error")
	w, r, err := database.InitDB(filepath.Join(dir, "native.db"))
	require.NoError(t, err)
	defer w.Close()
	defer r.Close()
	db := database.NewDBWrapper(w, r)
	defer db.StopExternalQueries()
	gin.SetMode(gin.TestMode)
	runtimeConfig := &config.Config{Vars: config.Vars{WebhookSecret: "synthetic-secret", GitHubHost: "github.com"}}
	h, err := handlers.NewWebhookHandlerWithCICompletion(runtimeConfig, db, nil, nil, opts)
	require.NoError(t, err)
	defer h.Shutdown()
	router := gin.New()
	router.POST("/webhook", handlers.ValidateGitHubWebhook(runtimeConfig), h.Handle())

	const guid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	const runID = "9007199254740993"
	const repoID = "9223372036854775807"
	completed := time.Now().UTC().Truncate(time.Millisecond).Add(providerOffset)
	payload := fmt.Sprintf(`{"action":"completed","repository":{"name":"fixture","id":%s,"full_name":"owner/fixture","url":"https://api.github.com/repos/owner/fixture"},"workflow_run":{"id":%s,"name":"Build CI","status":"completed","run_attempt":2,"head_sha":"0123456789012345678901234567890123456789","html_url":"https://example.invalid/not-trusted","display_title":"ignored","created_at":%q,"run_started_at":%q,"updated_at":%q,"conclusion":"success","repository":{"id":%s,"full_name":"owner/fixture"}}}`, repoID, runID, now.Add(-time.Minute).Format(time.RFC3339), now.Add(-time.Second).Format(time.RFC3339), completed.Format("2006-01-02T15:04:05.000Z"), repoID)
	var received <-chan nativeHandoffResult
	if wantHandoff {
		received = listenNativeHandoff(t, listener, r, guid)
	}
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(payload))
	mac := hmac.New(sha256.New, []byte(runtimeConfig.Vars.WebhookSecret))
	_, _ = mac.Write([]byte(payload))
	req.Header.Set(handlers.GitHubSignatureHeader, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	req.Header.Set(handlers.GitHubEventHeader, "workflow_run")
	req.Header.Set(handlers.GitHubDeliveryHeader, guid)
	ack := httptest.NewRecorder()
	leadBefore := nativeCIObservation(t, "provider_clock_lead_exceeded")
	reservedBefore := nativeCIObservation(t, "reserved")
	router.ServeHTTP(ack, req)
	require.Equal(t, http.StatusAccepted, ack.Code)
	require.Empty(t, ack.Result().Header.Get(handlers.CIReceiptHeader))
	if !wantHandoff {
		// Over-bound provider clock must not alter ordinary native ingestion.
		require.Eventually(t, func() bool { return nativeReceiptCommitted(r, guid) }, 3*time.Second, 10*time.Millisecond)
		// No socket is insufficient: a later projection or signer could
		// refuse an event even if admission incorrectly reserved it.
		require.Equal(t, leadBefore+1, nativeCIObservation(t, "provider_clock_lead_exceeded"))
		require.Equal(t, reservedBefore, nativeCIObservation(t, "reserved"))
		requireNoNativeSocketConnection(t, listener, 100*time.Millisecond, "over-bound native event handed off")
		return
	}
	requireNativeHandoff(t, received, pub, repoID, runID, completed, providerOffset)
	require.Equal(t, leadBefore, nativeCIObservation(t, "provider_clock_lead_exceeded"))
	require.Equal(t, reservedBefore+1, nativeCIObservation(t, "reserved"))
	// The receiver acknowledgement is a temporary local mock only, not
	// evidence of subscriber delivery or actual Project membership.
	requireNoNativeSocketConnection(t, listener, 40*time.Millisecond, "unexpected retry")
}

// nativeCIObservation reads the real fixed-label operational counter.
// The literal expectations deliberately do not reuse admission's classifier.
func nativeCIObservation(t *testing.T, outcome string) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, metrics.GetRegistry().CICompletionObservationsTotal.WithLabelValues("native_enabled", outcome).Write(&m))
	require.NotNil(t, m.Counter)
	return m.GetCounter().GetValue()
}

type nativeHandoffResult struct {
	body envelope
	err  error
}

func nativeReceiptCommitted(r *sql.DB, guid string) bool {
	var outcome string
	var committed int
	return r.QueryRow("SELECT outcome,native_effect_committed FROM webhook_admission_receipts WHERE delivery_id=?", guid).Scan(&outcome, &committed) == nil && outcome == "processed" && committed == 1
}

func listenNativeHandoff(t *testing.T, listener *net.UnixListener, r *sql.DB, guid string) <-chan nativeHandoffResult {
	t.Helper()
	received := make(chan nativeHandoffResult, 1)
	require.NoError(t, listener.SetDeadline(time.Now().Add(5*time.Second)))
	go func() { received <- receiveFinalizedNativeHandoff(listener, r, guid) }()
	return received
}

func receiveFinalizedNativeHandoff(listener *net.UnixListener, r *sql.DB, guid string) nativeHandoffResult {
	var result nativeHandoffResult
	c, err := listener.AcceptUnix()
	if err != nil {
		result.err = err
		return result
	}
	defer c.Close()
	if err = c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		result.err = err
		return result
	}
	raw, err := io.ReadAll(c)
	if err != nil {
		result.err = err
		return result
	}
	if err = json.Unmarshal(raw, &result.body); err != nil {
		result.err = err
		return result
	}
	if !nativeReceiptCommitted(r, guid) {
		result.err = fmt.Errorf("handoff before exact finalized native receipt")
		return result
	}
	_, result.err = io.WriteString(c, "{\"ok\":true,\"result\":{\"status\":\"claimed\"}}\n")
	return result
}

func requireNativeHandoff(t *testing.T, received <-chan nativeHandoffResult, pub ed25519.PublicKey, repoID, runID string, completed time.Time, providerOffset time.Duration) {
	t.Helper()
	select {
	case got := <-received:
		require.NoError(t, got.err)
		require.Equal(t, repoID, got.body.Candidate.RepositoryID)
		require.Equal(t, runID, got.body.Candidate.RunID)
		require.Equal(t, "2", got.body.Candidate.Attempt)
		require.Equal(t, "owner/fixture", got.body.Candidate.Repository)
		require.Equal(t, completed.Format("2006-01-02T15:04:05.000Z"), got.body.Candidate.CompletedAt)
		actualReceived, err := time.Parse(time.RFC3339Nano, got.body.Candidate.ReceivedAt)
		require.NoError(t, err)
		expiryBase := completed
		if providerOffset > 0 {
			// The wall-clock HMAC/receipt/socket fixture is valid only when
			// receipt still precedes provider completion. A host stall beyond
			// the intended lead must fail, not certify an ordinary completion
			// as a bounded-skew pass. Deterministic projection/signing tests
			// separately cover exact and fractional lead boundaries.
			require.True(t, actualReceived.Before(completed), "fixture must actually exercise a future provider timestamp")
			require.LessOrEqual(t, completed.Sub(actualReceived), 3*time.Second)
			expiryBase = actualReceived
		}
		require.Equal(t, expiryBase.Add(5*time.Minute).Format("2006-01-02T15:04:05.000Z"), got.body.Candidate.ValidUntil)
		sig, err := base64.RawURLEncoding.DecodeString(got.body.Signature)
		require.NoError(t, err)
		require.True(t, ed25519.Verify(pub, canonicalEnvelope(got.body), sig))
	case <-time.After(6 * time.Second):
		t.Fatal("native signed socket candidate missing")
	}
}

func requireNoNativeSocketConnection(t *testing.T, listener *net.UnixListener, wait time.Duration, message string) {
	t.Helper()
	require.NoError(t, listener.SetDeadline(time.Now().Add(wait)))
	c, err := listener.AcceptUnix()
	if c != nil {
		_ = c.Close()
		t.Fatal(message)
	}
	var timeout net.Error
	require.ErrorAs(t, err, &timeout)
	require.True(t, timeout.Timeout())
}

func TestNativeEnabledUnavailablePrivateSocketRefuses(t *testing.T) {
	// The existing private transport is shared; absent socket is a bounded
	// failure, never an instruction to retry or fall back to another target.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.ErrorIs(t, sendFrame(ctx, filepath.Join(privateTestDirectory(t), "ep-ci.sock"), []byte("{}\n")), senderDenied)
}
