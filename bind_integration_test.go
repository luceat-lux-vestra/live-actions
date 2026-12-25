//go:build unix

package main

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Run the real embedded-frontend application in a separate process so config
// failures and signal handling cannot terminate the test runner. The child
// receives only synthetic credentials and a disposable database directory.
func TestExplicitBindEntryProcess(t *testing.T) {
	if os.Getenv("LIVE_ACTIONS_BIND_TEST_CHILD") != "1" {
		return
	}
	main()
}

type bindTestProcess struct {
	cmd    *exec.Cmd
	output string
	done   chan struct{}
	err    error // published by closing done
}

func startBindTestProcess(t *testing.T, address, port, dbPath string) *bindTestProcess {
	t.Helper()
	logFile, err := os.CreateTemp(t.TempDir(), "entry-*.log")
	require.NoError(t, err)
	cmd := exec.Command(os.Args[0], "-test.run=^TestExplicitBindEntryProcess$")
	cmd.Env = []string{
		"LIVE_ACTIONS_BIND_TEST_CHILD=1",
		"HOME=" + t.TempDir(),
		"TMPDIR=" + t.TempDir(),
		"ENVIRONMENT=development",
		"LOG_LEVEL=info",
		"WEBHOOK_TRANSPORT=http",
		"WEBHOOK_SECRET=synthetic-bind-test-only",
		"RUN_RECONCILIATION_TOKEN=",
		"EXTERNAL_CHECK_RECONCILIATION_ENABLED=false",
		"BIND_ADDRESS=" + address,
		"PORT=" + port,
		"DATABASE_PATH=" + dbPath,
	}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	err = cmd.Start()
	require.NoError(t, logFile.Close())
	require.NoError(t, err)
	p := &bindTestProcess{cmd: cmd, output: logFile.Name(), done: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = cmd.Process.Kill()
			<-p.done
		}
	})
	return p
}

func (p *bindTestProcess) log() string {
	data, _ := os.ReadFile(p.output)
	return string(data)
}

func (p *bindTestProcess) wait(t *testing.T, valid bool) {
	t.Helper()
	select {
	case <-p.done:
		if valid {
			require.NoError(t, p.err, "%s", p.log())
		} else {
			require.Error(t, p.err, "%s", p.log())
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("application did not exit: %s", p.log())
	}
}

func TestExplicitBindErrorsBeforeDatabaseInitialization(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = occupied.Close() })
	_, port, err := net.SplitHostPort(occupied.Addr().String())
	require.NoError(t, err)
	for _, tc := range []struct{ name, bind, port, diagnostic string }{
		{"wildcard", "0.0.0.0", "8080", "BIND_ADDRESS must be"},
		{"hostname", "localhost", "8080", "BIND_ADDRESS must be"},
		{"address_with_port", "127.0.0.1:8080", "8080", "BIND_ADDRESS must be"},
		{"empty", "", "8080", "BIND_ADDRESS must be"},
		{"invalid_port", "127.0.0.1", "65536", "PORT must be"},
		{"occupied_port", "127.0.0.1", port, "Failed to bind explicit listen address"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// An occupied or invalid explicit endpoint must fail before even
			// creating the parent directory of the database.
			dbDir := filepath.Join(t.TempDir(), "must-not-exist")
			p := startBindTestProcess(t, tc.bind, tc.port, filepath.Join(dbDir, "live.db"))
			p.wait(t, false)
			require.Contains(t, p.log(), tc.diagnostic)
			_, err := os.Stat(dbDir)
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}

func TestExplicitLoopbackApplicationEntry(t *testing.T) {
	testExplicitLoopbackApplicationEntry(t, "127.0.0.1")
}

func TestExplicitIPv6LoopbackApplicationEntry(t *testing.T) {
	listener, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	require.NoError(t, listener.Close())
	testExplicitLoopbackApplicationEntry(t, "::1")
}

func testExplicitLoopbackApplicationEntry(t *testing.T, bindAddress string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "live.db")
	p := startBindTestProcess(t, bindAddress, "0", dbPath)
	addressPattern := regexp.MustCompile(`"listen_address"\s*:\s*"([^"]+)"`)
	var address string
	deadline := time.Now().Add(15 * time.Second)
	for address == "" && time.Now().Before(deadline) {
		if match := addressPattern.FindStringSubmatch(p.log()); len(match) == 2 {
			address = match[1]
			break
		}
		select {
		case <-p.done:
			t.Fatalf("application exited before binding: %s", p.log())
		case <-time.After(25 * time.Millisecond):
		}
	}
	require.NotEmpty(t, address, "%s", p.log())
	host, port, err := net.SplitHostPort(address)
	require.NoError(t, err)
	require.Equal(t, bindAddress, host) // the actual reserved listener, not a configured string
	require.NotEqual(t, "0", port)
	base := "http://" + address
	client := &http.Client{Transport: &http.Transport{}, Timeout: 8 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	for _, endpoint := range []string{"/healthz", "/readyz"} {
		require.Eventually(t, func() bool {
			resp, err := client.Get(base + endpoint)
			if err != nil {
				return false
			}
			defer resp.Body.Close()
			return resp.StatusCode == http.StatusOK
		}, 10*time.Second, 50*time.Millisecond, "%s: %s", endpoint, p.log())
	}
	get := func(path string) []byte {
		t.Helper()
		resp, err := client.Get(base + path)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		body, err := io.ReadAll(io.LimitReader(resp.Body, 10<<20))
		require.NoError(t, err)
		return body
	}
	index := get("/")
	require.Contains(t, string(index), `id="root"`)
	assets := regexp.MustCompile(`(?:src|href)="(/assets/[^"\s]+\.(?:js|css))"`).FindAllStringSubmatch(string(index), -1)
	var script, stylesheet bool
	for _, asset := range assets {
		require.NotEmpty(t, get(asset[1]))
		script = script || strings.HasSuffix(asset[1], ".js")
		stylesheet = stylesheet || strings.HasSuffix(asset[1], ".css")
	}
	require.True(t, script && stylesheet, "the real embedded entry assets must be served")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/events", nil)
	require.NoError(t, err)
	stream.Header.Set("Origin", base)
	streamClient := &http.Client{Transport: &http.Transport{}}
	t.Cleanup(streamClient.CloseIdleConnections)
	resp, err := streamClient.Do(stream)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, resp.Header.Get("Content-Type"), "text/event-stream")
	scanner := bufio.NewScanner(resp.Body)
	var connected, metrics bool
	for scanner.Scan() {
		line := scanner.Text()
		connected = connected || strings.Contains(line, "SSE connection established")
		metrics = metrics || strings.Contains(line, "metrics_update")
		if connected && metrics {
			break
		}
	}
	require.NoError(t, scanner.Err())
	require.True(t, connected && metrics, "expected actual connected and initial metric frames")

	// The same local HTTP server must retain the authenticated admission
	// boundary and durably accept a benign synthetic status event.
	const delivery = "fixture-explicit-loopback"
	payload := fmt.Sprintf(`{"id":41,"repository":{"id":12,"full_name":"fixture/repo"},"sha":"0123456789012345678901234567890123456789","context":"ci/test","state":"success","created_at":%q}`, time.Now().UTC().Format(time.RFC3339))
	webhook := func(sign bool) *http.Response {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, base+"/webhook", strings.NewReader(payload))
		require.NoError(t, err)
		req.Header.Set("X-GitHub-Event", "status")
		req.Header.Set("X-GitHub-Delivery", delivery)
		if sign {
			mac := hmac.New(sha256.New, []byte("synthetic-bind-test-only"))
			_, err := mac.Write([]byte(payload))
			require.NoError(t, err)
			req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		}
		res, err := client.Do(req)
		require.NoError(t, err)
		t.Cleanup(func() { _ = res.Body.Close() })
		return res
	}
	require.Equal(t, http.StatusUnauthorized, webhook(false).StatusCode)
	require.Equal(t, http.StatusAccepted, webhook(true).StatusCode)

	uri := url.URL{Scheme: "file", Path: dbPath, RawQuery: "mode=ro"}
	type receiptSnapshot struct {
		state        string
		committed    int
		fingerprint  []byte
		pendingBody  sql.NullString
		pendingState sql.NullString
		observations int
	}
	readReceipt := func() (receiptSnapshot, error) {
		var snapshot receiptSnapshot
		db, err := sql.Open("sqlite", uri.String())
		if err != nil {
			return snapshot, err
		}
		defer db.Close()
		queryCtx, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		err = db.QueryRowContext(queryCtx, `SELECT r.outcome, r.native_effect_committed, r.fingerprint,
			(SELECT raw_payload FROM webhook_events WHERE delivery_id=r.delivery_id),
			(SELECT status FROM webhook_events WHERE delivery_id=r.delivery_id),
			(SELECT COUNT(*) FROM commit_status_observations WHERE delivery_id=r.delivery_id AND repository_id=12 AND status_id=41 AND context_key='ci/test')
			FROM webhook_admission_receipts r WHERE r.delivery_id=?`, delivery).Scan(
			&snapshot.state, &snapshot.committed, &snapshot.fingerprint, &snapshot.pendingBody, &snapshot.pendingState, &snapshot.observations)
		return snapshot, err
	}
	// HTTP 202 acknowledges a committed receipt, not completion of the
	// asynchronous replay worker. Check the receipt immediately; if it is
	// still pending, the precise signed body must remain replayable.
	accepted, err := readReceipt()
	require.NoError(t, err)
	require.Contains(t, []string{"pending", "processed"}, accepted.state)
	fingerprint := sha256.Sum256([]byte(payload))
	require.Equal(t, fingerprint[:], accepted.fingerprint)
	if accepted.state == "pending" {
		require.True(t, accepted.pendingBody.Valid && accepted.pendingState.Valid)
		require.Equal(t, payload, accepted.pendingBody.String)
		require.Equal(t, "pending", accepted.pendingState.String)
	}

	// Confirm actual processing while the service is still running. Normal
	// shutdown is allowed to retain durable pending work for restart, so this
	// bind/entry smoke test must not require shutdown itself to finish replay.
	require.Eventually(t, func() bool {
		s, err := readReceipt()
		return err == nil && s.state == "processed" && s.observations == 1
	}, 8*time.Second, 50*time.Millisecond, "accepted status did not finish processing: %s", p.log())
	processed, err := readReceipt()
	require.NoError(t, err)
	require.Equal(t, "processed", processed.state)
	require.Equal(t, fingerprint[:], processed.fingerprint)
	// External commit-status observations deliberately do not claim a native
	// workflow effect. Verify the actual persisted observation instead.
	require.Zero(t, processed.committed)
	require.False(t, processed.pendingBody.Valid)
	require.Equal(t, 1, processed.observations)

	// Stop with a real active SSE connection after observing the accepted
	// event's processed state. The stream request has an overall deadline;
	// also give the shutdown phase its own bounded diagnostic.
	require.NoError(t, p.cmd.Process.Signal(syscall.SIGTERM))
	drainDone := make(chan error, 1)
	go func() {
		for scanner.Scan() {
		}
		drainDone <- scanner.Err()
	}()
	select {
	case err := <-drainDone:
		require.NoError(t, err, "SSE stream did not close cleanly during shutdown")
	case <-time.After(8 * time.Second):
		cancel()
		t.Fatalf("SSE stream remained open after SIGTERM: %s", p.log())
	}
	p.wait(t, true)
	persisted, err := readReceipt()
	require.NoError(t, err)
	require.Equal(t, processed, persisted, "observed processed receipt and observation must survive shutdown")
}
