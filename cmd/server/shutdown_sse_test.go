package server

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/handlers"
	"github.com/gateixeira/live-actions/internal/config"
	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// Exercise the actual dashboard stream and signed local webhook entry point
// on one disposable HTTP server. A real SQLite writer reservation keeps an
// admitted request in flight until we deliberately allow it to commit.
func TestGracefulShutdownEndsDashboardStreamsBeforeAdmittedRequestCompletes(t *testing.T) {
	logger.InitLogger("error")
	cfg := &config.Config{Vars: config.Vars{WebhookSecret: "local-fixture-only"}}
	wdb, rdb, err := database.InitDB(filepath.Join(t.TempDir(), "drain.db"))
	require.NoError(t, err)
	defer wdb.Close()
	defer rdb.Close()
	db := database.NewDBWrapper(wdb, rdb)
	defer db.StopExternalQueries()
	webhook := handlers.NewWebhookHandler(cfg, db)
	defer webhook.Shutdown()

	dashboard := &handlers.SSEHandler{}
	r := gin.New()
	srv := &http.Server{
		Handler:      r,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}
	gs := NewGracefulShutdown(srv, 5*time.Second, webhook.CloseAdmission)
	r.GET("/events", handlers.ValidateSSEOrigin(), dashboard.HandleSSEUntil(gs.ShutdownStarted()))
	r.POST("/webhook", handlers.ValidateGitHubWebhook(cfg), webhook.Handle())

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(listener) }()
	defer func() {
		_ = srv.Close()
		gs.shutdown()
	}()
	client := &http.Client{Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancel()
	baseURL := "http://" + listener.Addr().String()

	streamDone := make([]chan error, 2)
	for i := range streamDone {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/events", nil)
		require.NoError(t, err)
		req.Header.Set("Origin", baseURL)
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
		reader := bufio.NewReader(resp.Body)
		var initial strings.Builder
		for {
			line, err := reader.ReadString('\n')
			require.NoError(t, err)
			initial.WriteString(line)
			if strings.TrimSpace(line) == "" {
				break
			}
		}
		require.Contains(t, initial.String(), "SSE connection established")
		streamDone[i] = make(chan error, 1)
		go func(done chan<- error, reader *bufio.Reader) {
			_, err := io.Copy(io.Discard, reader)
			done <- err
		}(streamDone[i], reader)
	}
	require.Equal(t, len(streamDone), dashboard.SubscriberCount())

	tx, err := wdb.Begin()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	const delivery = "synthetic-drain-status"
	const payload = `{"id":41,"repository":{"id":12,"full_name":"fixture/repo"},"sha":"0123456789012345678901234567890123456789","context":"ci/test","state":"success","created_at":"2026-12-11T12:00:00Z"}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/webhook", strings.NewReader(payload))
	require.NoError(t, err)
	mac := hmac.New(sha256.New, []byte(cfg.Vars.WebhookSecret))
	_, err = mac.Write([]byte(payload))
	require.NoError(t, err)
	req.Header.Set(handlers.GitHubSignatureHeader, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	req.Header.Set(handlers.GitHubEventHeader, "status")
	req.Header.Set(handlers.GitHubDeliveryHeader, delivery)
	type response struct {
		status int
		err    error
	}
	admittedDone := make(chan response, 1)
	go func() {
		resp, err := client.Do(req)
		if err != nil {
			admittedDone <- response{err: err}
			return
		}
		defer resp.Body.Close()
		_, err = io.Copy(io.Discard, resp.Body)
		admittedDone <- response{status: resp.StatusCode, err: err}
	}()
	require.Eventually(t, func() bool {
		return webhook.OrderingService().IngestQueueLen() == 1
	}, time.Second, time.Millisecond)

	start := time.Now()
	go gs.shutdown()
	require.Eventually(t, gs.IsShuttingDown, time.Second, time.Millisecond)
	require.True(t, webhook.OrderingService().AdmissionClosed())
	done := make(chan struct{})
	go func() { gs.Wait(); close(done) }()
	for _, stream := range streamDone {
		select {
		case err := <-stream:
			require.NoError(t, err, "server should finish SSE without forcing a connection close")
		case <-time.After(time.Second):
			t.Fatal("dashboard stream remained open during HTTP shutdown with admitted work")
		}
	}
	t.Logf("both dashboard streams ended after %s while SQLite writer held", time.Since(start))
	require.Zero(t, dashboard.SubscriberCount())
	select {
	case <-admittedDone:
		t.Fatal("admitted request completed before the held writer was released")
	case <-done:
		t.Fatal("HTTP shutdown completed before the admitted request resolved")
	default:
	}
	require.NoError(t, tx.Rollback())
	select {
	case res := <-admittedDone:
		require.NoError(t, res.err)
		require.Equal(t, http.StatusAccepted, res.status)
	case <-time.After(time.Second):
		t.Fatal("admitted request did not commit after writer release")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("HTTP shutdown did not complete after the admitted request resolved")
	}
	require.ErrorIs(t, <-serveDone, http.ErrServerClosed)
	require.NoError(t, srv.Close())
	gs.shutdown() // Repeated shutdown must leave the completed state unchanged.
	require.True(t, gs.IsShuttingDown())
	webhook.Shutdown() // replay stops only after HTTP drain, as in the server.
	var outcome string
	require.NoError(t, rdb.QueryRow("SELECT outcome FROM webhook_admission_receipts WHERE delivery_id=?", delivery).Scan(&outcome))
	require.Contains(t, []string{"pending", "processed"}, outcome)
	require.NoError(t, ctx.Err(), "test clients should not need cancellation to drain")
}

// Verify the handler's late-arrival behavior in-process. The actual listener
// is already stopping, but an HTTP dispatch that has reached the dashboard
// route after the admission boundary must not create a new stream.
func TestGracefulShutdownRejectsLateDashboardStream(t *testing.T) {
	logger.InitLogger("error")
	r := gin.New()
	dashboard := &handlers.SSEHandler{}
	gs := NewGracefulShutdown(&http.Server{Handler: r}, time.Second, nil)
	var refreshed bool
	r.GET("/events", handlers.ValidateSSEOrigin(), dashboard.HandleSSEUntil(gs.ShutdownStarted(), func() { refreshed = true }))
	gs.shutdown()
	gs.shutdown()

	req := httptest.NewRequest(http.MethodGet, "http://localhost/events", nil)
	req.Header.Set("Origin", "http://localhost")
	resp := httptest.NewRecorder()
	r.ServeHTTP(resp, req)
	require.Equal(t, http.StatusServiceUnavailable, resp.Code)
	require.NotEqual(t, "text/event-stream", resp.Header().Get("Content-Type"))
	require.False(t, refreshed)
	require.Zero(t, dashboard.SubscriberCount())
}
