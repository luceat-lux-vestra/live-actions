package handlers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gateixeira/live-actions/pkg/metrics"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type privateTimeout struct{}

func (privateTimeout) Error() string   { return "private raw error marker" }
func (privateTimeout) Timeout() bool   { return true }
func (privateTimeout) Temporary() bool { return true }

type partialDiagnosticReader struct {
	sent bool
	err  error
}

func (r *partialDiagnosticReader) Read(p []byte) (int, error) {
	if r.sent {
		return 0, r.err
	}
	r.sent = true
	return copy(p, []byte("private body marker")), r.err
}
func (*partialDiagnosticReader) Close() error { return nil }

func TestPreHMACBodyReadFailureRecordsSafeCorrelationOnly(t *testing.T) {
	cases := []struct {
		name                                   string
		err                                    error
		reason, event, delivery, expectedEvent string
	}{
		{"timeout", privateTimeout{}, "timeout", "workflow_job", "36be681a-009e-11f2-86e2-7a6d3c23807c", "workflow_job"},
		{"canceled", context.Canceled, "canceled", "secret unknown event", "secret unknown id", "other"},
		{"truncated", io.ErrUnexpectedEOF, "truncated", "check_run", "invalid", "check_run"},
		{"other", errors.New("private raw error marker"), "other", "check_run", "invalid", "check_run"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			router, cfg := setupWebhookTest()
			prior := logger.Logger
			core, entries := observer.New(zap.ErrorLevel)
			logger.Logger = zap.New(core)
			t.Cleanup(func() { logger.Logger = prior })
			reached := false
			router.POST("/webhook", ValidateGitHubWebhook(cfg), func(c *gin.Context) { reached = true; c.Status(202) })
			req := httptest.NewRequest("POST", "/webhook", &partialDiagnosticReader{err: tc.err})
			req.Header.Set(GitHubSignatureHeader, "private signature marker")
			req.Header.Set(GitHubEventHeader, tc.event)
			req.Header.Set(GitHubDeliveryHeader, tc.delivery)
			expectedEvent := tc.expectedEvent
			counter := metrics.GetRegistry().WebhookBodyReadFailuresTotal.WithLabelValues(tc.reason, expectedEvent)
			failureBefore := bodyReadDurationCount(t, "failure")
			successBefore := bodyReadDurationCount(t, "success")
			var before dto.Metric
			require.NoError(t, counter.Write(&before))
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			require.Equal(t, http.StatusInternalServerError, w.Code)
			require.False(t, reached)
			var after dto.Metric
			require.NoError(t, counter.Write(&after))
			require.Equal(t, before.GetCounter().GetValue()+1, after.GetCounter().GetValue())
			require.Equal(t, failureBefore+1, bodyReadDurationCount(t, "failure"))
			require.Equal(t, successBefore, bodyReadDurationCount(t, "success"))
			require.Equal(t, 1, entries.Len())
			fields := entries.All()[0].ContextMap()
			require.Equal(t, "pre_hmac_body_read", fields["stage"])
			require.Equal(t, tc.reason, fields["reason"])
			require.Equal(t, expectedEvent, fields["unverified_event_hint"])
			require.EqualValues(t, len("private body marker"), fields["bytes_read"])
			require.NotContains(t, fields, "error")
			require.NotContains(t, fields, "body")
			require.NotContains(t, fmt.Sprint(fields), "private")
			require.NotContains(t, fmt.Sprint(fields), "secret unknown")
			if tc.name == "timeout" {
				require.Equal(t, tc.delivery, fields["unverified_delivery_hint"])
			} else {
				require.NotContains(t, fields, "unverified_delivery_hint")
			}
			require.NotContains(t, w.Body.String(), "private")
		})
	}
}

// Read the actual scrape-facing histogram sample count, not a helper that
// shares production's label classification.
func bodyReadDurationCount(t *testing.T, outcome string) uint64 {
	t.Helper()
	metric, ok := metrics.GetRegistry().WebhookBodyReadDurationSeconds.WithLabelValues(outcome).(prometheus.Metric)
	require.True(t, ok)
	var m dto.Metric
	require.NoError(t, metric.Write(&m))
	require.NotNil(t, m.Histogram)
	return m.GetHistogram().GetSampleCount()
}

func TestPreHMACReadDurationSuccessIsNotAdmissionSuccess(t *testing.T) {
	router, cfg := setupWebhookTest()
	router.POST("/webhook", ValidateGitHubWebhook(cfg), func(c *gin.Context) { t.Fatal("invalid HMAC reached admission") })
	successBefore := bodyReadDurationCount(t, "success")
	failureBefore := bodyReadDurationCount(t, "failure")
	req := httptest.NewRequest("POST", "/webhook", strings.NewReader("readable body"))
	req.Header.Set(GitHubSignatureHeader, "sha256=00")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	require.Equal(t, http.StatusUnauthorized, w.Code)
	require.Equal(t, successBefore+1, bodyReadDurationCount(t, "success"))
	require.Equal(t, failureBefore, bodyReadDurationCount(t, "failure"))
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	foundHistogram := false
	for _, f := range families {
		switch f.GetName() {
		case "live_actions_webhook_body_read_duration_seconds":
			foundHistogram = true
			for _, m := range f.Metric {
				require.Len(t, m.Label, 1)
				require.Equal(t, "outcome", m.Label[0].GetName())
				require.Contains(t, []string{"success", "failure"}, m.Label[0].GetValue())
			}
		case "live_actions_webhook_body_read_failures_total":
			for _, m := range f.Metric {
				for _, label := range m.Label {
					if label.GetName() == "event_hint" {
						require.Contains(t, []string{"check_run", "workflow_job", "workflow_run", "status", "issue_comment", "pull_request_review", "ping", "other"}, label.GetValue())
					}
				}
			}
		}
	}
	require.True(t, foundHistogram)
}
