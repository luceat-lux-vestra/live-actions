package handlers

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gateixeira/live-actions/pkg/metrics"
	"github.com/gin-gonic/gin"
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
		name                    string
		err                     error
		reason, event, delivery string
	}{
		{"timeout", privateTimeout{}, "timeout", "workflow_job", "36be681a-009e-11f2-86e2-7a6d3c23807c"},
		{"canceled", context.Canceled, "canceled", "secret unknown event", "secret unknown id"},
		{"truncated", io.ErrUnexpectedEOF, "truncated", "check_run", "invalid"},
		{"other", errors.New("private raw error marker"), "other", "check_run", "invalid"},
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
			expectedEvent := unverifiedEventHint(tc.event)
			counter := metrics.GetRegistry().WebhookBodyReadFailuresTotal.WithLabelValues(tc.reason, expectedEvent)
			var before dto.Metric
			require.NoError(t, counter.Write(&before))
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			require.Equal(t, http.StatusInternalServerError, w.Code)
			require.False(t, reached)
			var after dto.Metric
			require.NoError(t, counter.Write(&after))
			require.Equal(t, before.GetCounter().GetValue()+1, after.GetCounter().GetValue())
			require.Equal(t, 1, entries.Len())
			fields := entries.All()[0].ContextMap()
			require.Equal(t, "pre_hmac_body_read", fields["stage"])
			require.Equal(t, tc.reason, fields["reason"])
			require.Equal(t, expectedEvent, fields["unverified_event_hint"])
			require.EqualValues(t, len("private body marker"), fields["bytes_read"])
			require.NotContains(t, fields, "error")
			require.NotContains(t, fields, "body")
			if tc.name == "timeout" {
				require.Equal(t, tc.delivery, fields["unverified_delivery_hint"])
			} else {
				require.NotContains(t, fields, "unverified_delivery_hint")
			}
			require.NotContains(t, w.Body.String(), "private")
		})
	}
}
