//go:build linux || (darwin && !ios)

package ciattest

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/handlers"
	"github.com/stretchr/testify/require"
)

func privateTestDirectory(t *testing.T) string {
	t.Helper()
	dir, e := os.MkdirTemp("/tmp", "ep-ci-fixture-")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	canonical, e := filepath.EvalSymlinks(dir)
	if e != nil {
		t.Fatal(e)
	}
	return canonical
}

func TestSenderPrivateSocketHalfCloseAndNoRetry(t *testing.T) {
	dir := privateTestDirectory(t)
	path := filepath.Join(dir, "ep-ci.sock")
	l, e := net.Listen("unix", path)
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	require.NoError(t, os.Chmod(path, 0o600))
	type socketResult struct {
		body string
		err  error
	}
	done := make(chan socketResult, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			done <- socketResult{err: err}
			return
		}
		defer c.Close()
		raw, err := io.ReadAll(c)
		if err != nil {
			done <- socketResult{err: err}
			return
		}
		response := `{"ok":true,"result":{"status":"claimed"}}` + "\n"
		n, err := io.WriteString(c, response)
		if err == nil && n != len(response) {
			err = io.ErrShortWrite
		}
		done <- socketResult{body: string(raw), err: err}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if e = sendFrame(ctx, path, []byte("{}\n")); e != nil {
		t.Fatal(e)
	}
	select {
	case got := <-done:
		require.NoError(t, got.err)
		require.Equal(t, "{}\n", got.body)
	case <-time.After(time.Second):
		t.Fatal("socket fixture result missing")
	}
	require.NoError(t, os.Chmod(path, 0o666))
	if e = sendFrame(ctx, path, []byte("{}\n")); e == nil {
		t.Fatal("insecure socket allowed")
	}
}
func TestSourceOptionsDefaultCanaryNoSendKeyAndEnabledRequiresKey(t *testing.T) {
	dir := privateTestDirectory(t)
	tokenPath := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte(token), 0o600))
	cfgPath := filepath.Join(dir, "config.json")
	now := time.Now().UTC()
	cfg := sourceConfig{Mode: "attest", Owner: "owner", WebhookURL: webhook, ActivatedAt: now.Add(-time.Second).Format(time.RFC3339Nano), WebhookTokenFile: tokenPath, CanaryRepositoryID: "123"}
	write := func() {
		b, err := json.Marshal(cfg)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(cfgPath, b, 0o600))
	}
	write()
	o, e := LoadOptions(cfgPath, time.Now, nil)
	if e != nil || !o.RequireProviderReceipt || o.CanaryRepositoryID != "123" || o.Deliver(context.Background(), handlers.CICompletionCandidate{}) != nil {
		t.Fatal("no-send canary wiring")
	}
	cfg.Mode = "enabled"
	cfg.CanaryRepositoryID = ""
	cfg.Audience = "https://ep.example.test"
	cfg.SocketPath = filepath.Join(dir, "ep-ci.sock")
	write()
	if _, e = LoadOptions(cfgPath, time.Now, nil); e == nil {
		t.Fatal("enabled without private key")
	}
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	cfg.SigningKeyFile = filepath.Join(dir, "key")
	require.NoError(t, os.WriteFile(cfg.SigningKeyFile, []byte(base64.RawURLEncoding.EncodeToString(der)), 0o600))
	write()
	o, e = LoadOptions(cfgPath, time.Now, nil)
	if e != nil || o.CanaryRepositoryID != "" || !o.RequireProviderReceipt {
		t.Fatal("enabled private wiring")
	}
	cfg.SocketPath = filepath.Join(dir, "receiver.sock")
	require.True(t, privateParent(cfg.SocketPath)) // a valid private parent alone is insufficient
	write()
	_, err = LoadOptions(cfgPath, time.Now, nil)
	require.Error(t, err, "wrong socket basename must be refused at option loading")
	cfg.SocketPath = filepath.Join(dir, "ep-ci.sock")
	write()
	require.NoError(t, os.Chmod(tokenPath, 0o644))
	if _, e = LoadOptions(cfgPath, time.Now, nil); e == nil {
		t.Fatal("insecure token accepted")
	}
}

func TestPrivateFIFORefusesWithoutBlocking(t *testing.T) {
	dir := privateTestDirectory(t)
	path := filepath.Join(dir, "fifo")
	if e := syscall.Mkfifo(path, 0o600); e != nil {
		t.Fatal(e)
	}
	done := make(chan error, 1)
	go func() { _, e := privateRead(path, 1024); done <- e }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("FIFO allowed")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("private read blocked on FIFO")
	}
}

func TestSenderWrongPrivateSocketNameRefusesBeforeDial(t *testing.T) {
	path := filepath.Join(privateTestDirectory(t), "receiver.sock")
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	require.NoError(t, err)
	defer l.Close()
	require.NoError(t, os.Chmod(path, 0o600))
	require.True(t, privateParent(path))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.ErrorIs(t, sendFrame(ctx, path, []byte("{}\n")), senderDenied)
	// A generic failed read/write is not a sufficient negative: prove the
	// actual wrong-name private socket never saw a connection.
	require.NoError(t, l.SetDeadline(time.Now().Add(30*time.Millisecond)))
	c, err := l.AcceptUnix()
	if c != nil {
		_ = c.Close()
		t.Fatal("wrong-name socket was dialed")
	}
	var timeout net.Error
	require.ErrorAs(t, err, &timeout)
	require.True(t, timeout.Timeout())
}
