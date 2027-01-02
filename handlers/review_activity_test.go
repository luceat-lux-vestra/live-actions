package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

const reviewRequestPayload = `{"action":"created","repository":{"id":12,"full_name":"owner/repo"},"issue":{"number":3,"pull_request":{}},"comment":{"id":41,"user":{"login":"owner","type":"User"},"body":"/review -i","created_at":"2026-12-12T12:00:00Z"},"sender":{"login":"owner","type":"User"}}`

func reviewCounterValue(t *testing.T, counter prometheus.Counter) float64 {
	t.Helper()
	var metric dto.Metric
	require.NoError(t, counter.Write(&metric))
	return metric.GetCounter().GetValue()
}

func TestSignedReviewActivityDelivery(t *testing.T) {
	router, cfg := setupWebhookTest()
	w, r, err := database.InitDB(filepath.Join(t.TempDir(), "review.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
	db := database.NewDBWrapper(w, r)
	h := NewWebhookHandler(cfg, db)
	defer h.Shutdown()
	router.POST("/webhook", ValidateGitHubWebhook(cfg), h.Handle())

	for _, tc := range []struct {
		name, body, delivery, outcome string
		status                        int
	}{
		{"valid", reviewRequestPayload, "delivery-a", "accepted", http.StatusAccepted},
		{"duplicate", reviewRequestPayload, "delivery-a", "accepted", http.StatusAccepted},
		{"ignored", strings.Replace(reviewRequestPayload, "/review -i", "normal comment", 1), "delivery-b", "ignored", http.StatusOK},
		{"invalid", strings.Replace(reviewRequestPayload, `"id":12`, `"id":0`, 1), "delivery-c", "rejected_invalid", http.StatusBadRequest},
		{"malformed", "{", "delivery-d", "rejected_invalid", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counter := metrics.GetRegistry().WebhookEventsTotal.WithLabelValues("issue_comment", tc.outcome)
			before := reviewCounterValue(t, counter)
			req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(tc.body))
			req.Header.Set(GitHubSignatureHeader, signPayload(cfg.Vars.WebhookSecret, []byte(tc.body)))
			req.Header.Set(GitHubEventHeader, "issue_comment")
			req.Header.Set(GitHubDeliveryHeader, tc.delivery)
			res := httptest.NewRecorder()
			router.ServeHTTP(res, req)
			require.Equal(t, tc.status, res.Code)
			require.Equal(t, before+1, reviewCounterValue(t, counter))
			if tc.status == http.StatusAccepted {
				require.Contains(t, res.Body.String(), `"status":"persisted"`)
			}
		})
	}

	rows, err := db.ListReviewActivity(context.Background(), 0, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "requested", rows[0].Kind)
	require.Equal(t, "Unclassified", rows[0].Provider)
	require.Equal(t, "incremental", rows[0].Mode)

	// A canceled HTTP request must not persist new observations.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	newPayload := strings.Replace(reviewRequestPayload, `"id":41`, `"id":42`, 1)
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(newPayload)).WithContext(ctx)
	req.Header.Set(GitHubSignatureHeader, signPayload(cfg.Vars.WebhookSecret, []byte(newPayload)))
	req.Header.Set(GitHubEventHeader, "issue_comment")
	req.Header.Set(GitHubDeliveryHeader, "delivery-canceled")
	res := httptest.NewRecorder()
	router.ServeHTTP(res, req)
	require.Equal(t, http.StatusServiceUnavailable, res.Code)
	rows, err = db.ListReviewActivity(context.Background(), 0, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)

	// Persistence errors must not be counted as accepted or ignored.
	require.NoError(t, w.Close())
	counter := metrics.GetRegistry().WebhookEventsTotal.WithLabelValues("issue_comment", "rejected_persistence")
	before := reviewCounterValue(t, counter)
	result := h.Ingest(context.Background(), "issue_comment", "delivery-e", []byte(reviewRequestPayload))
	require.Equal(t, http.StatusServiceUnavailable, result.Status)
	require.False(t, result.QueueFull)
	require.Equal(t, before+1, reviewCounterValue(t, counter))
}
