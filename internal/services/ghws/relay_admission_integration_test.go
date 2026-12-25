package ghws

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/handlers"
	"github.com/gateixeira/live-actions/internal/config"
	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// This adapter uses the actual shared durable ingestion entry point, just
// like the server's relay adapter. All network activity below is confined
// to a disposable local httptest relay and SQLite database.
type fixtureAdmissionAdapter struct {
	h *handlers.WebhookHandler
}

func (a fixtureAdmissionAdapter) Ingest(ctx context.Context, eventType, deliveryID string, body []byte) IngestResult {
	r := a.h.Ingest(ctx, eventType, deliveryID, body)
	return IngestResult{Status: r.Status, Message: r.Message, QueueFull: r.QueueFull}
}

// Exercise real relay ACK translation plus real durable admission. Closing
// the shared gate, as the server does before its HTTP drain, must not report
// a subsequent frame as accepted. This test proves only the local contract;
// it deliberately makes no assertion about a real relay retaining or
// redelivering the non-successful delivery.
func TestSubscriberDuringAdmissionDrainAcknowledgesOnlyDurableWork(t *testing.T) {
	wdb, rdb, err := database.InitDB(filepath.Join(t.TempDir(), "relay-fixture.db"))
	require.NoError(t, err)
	defer wdb.Close()
	defer rdb.Close()
	db := database.NewDBWrapper(wdb, rdb)
	h := handlers.NewWebhookHandler(&config.Config{}, db)
	defer h.Shutdown()

	activated := make(chan struct{})
	deleted := make(chan struct{}, 1)
	result := make(chan []wsAck, 1)
	relayErr := make(chan error, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("/repos/fixture/repo/hooks", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "fixture method", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(hookResponse{
			ID: 1, URL: "http://" + r.Host + "/repos/fixture/repo/hooks/1", WsURL: "ws://" + r.Host + "/ws",
		}); err != nil {
			relayErr <- err
		}
	})
	mux.HandleFunc("/repos/fixture/repo/hooks/1", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPatch:
			close(activated)
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			select {
			case deleted <- struct{}{}:
			default:
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "fixture method", http.StatusBadRequest)
		}
	})
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			relayErr <- err
			return
		}
		defer c.Close()
		select {
		case <-activated:
		case <-time.After(3 * time.Second):
			relayErr <- fmt.Errorf("fixture activation timed out")
			return
		}
		deadline := time.Now().Add(5 * time.Second)
		if err := c.SetReadDeadline(deadline); err != nil {
			relayErr <- err
			return
		}
		if err := c.SetWriteDeadline(deadline); err != nil {
			relayErr <- err
			return
		}
		const payload = `{"id":41,"repository":{"id":12,"full_name":"fixture/repo"},"sha":"0123456789012345678901234567890123456789","context":"ci/test","state":"success","created_at":"2026-12-11T12:00:00Z"}`
		acks := make([]wsAck, 0, 2)
		for i, id := range []string{"admitted-before-close", "rejected-after-close"} {
			if i == 1 {
				h.CloseAdmission()
			}
			frame := wsFrame{Header: map[string][]string{"X-Github-Event": {"status"}, "X-Github-Delivery": {id}}, Body: []byte(payload)}
			if err := c.WriteJSON(frame); err != nil {
				relayErr <- err
				return
			}
			var ack wsAck
			if err := c.ReadJSON(&ack); err != nil {
				relayErr <- err
				return
			}
			acks = append(acks, ack)
		}
		result <- acks
		if err := c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "fixture complete")); err != nil {
			relayErr <- err
		}
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()
	sub, err := NewSubscriber(Config{Token: "fixture-only", Repo: "fixture/repo", Events: []string{"status"}}, fixtureAdmissionAdapter{h})
	require.NoError(t, err)
	sub.apiBaseOverride = srv.URL
	sub.httpClient = srv.Client()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- sub.Run(ctx) }()

	select {
	case err := <-relayErr:
		require.NoError(t, err)
	case acks := <-result:
		require.Len(t, acks, 2)
		require.Equal(t, http.StatusAccepted, acks[0].Status)
		require.Contains(t, string(acks[0].Body), "persisted")
		require.Equal(t, http.StatusServiceUnavailable, acks[1].Status)
	case <-ctx.Done():
		t.Fatal("timed out waiting for local relay ACKs")
	}
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("local relay did not finish")
	}
	select {
	case <-deleted:
	case <-ctx.Done():
		t.Fatal("fixture hook cleanup did not finish")
	}
	h.Shutdown()
	var outcome string
	require.NoError(t, rdb.QueryRow("SELECT outcome FROM webhook_admission_receipts WHERE delivery_id='admitted-before-close'").Scan(&outcome))
	require.Contains(t, []string{"pending", "processed"}, outcome)
	require.ErrorIs(t, rdb.QueryRow("SELECT outcome FROM webhook_admission_receipts WHERE delivery_id='rejected-after-close'").Scan(&outcome), sql.ErrNoRows)
	var n int
	require.NoError(t, rdb.QueryRow("SELECT COUNT(*) FROM webhook_events WHERE delivery_id='rejected-after-close'").Scan(&n))
	require.Zero(t, n)
	select {
	case err := <-relayErr:
		require.NoError(t, err)
	default:
	}
}
