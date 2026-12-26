package handlers

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gateixeira/live-actions/pkg/metrics"
	"go.uber.org/zap"
)

// A pre-HMAC delivery ID is not authenticated evidence. Only canonical UUID
// syntax is permitted as a correlation hint; no arbitrary header is logged.
func unverifiedDeliveryHint(value string) string {
	if len(value) != 36 || value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return ""
	}
	compact := strings.ReplaceAll(value, "-", "")
	if len(compact) != 32 {
		return ""
	}
	if _, err := hex.DecodeString(compact); err != nil {
		return ""
	}
	return strings.ToLower(value)
}

func unverifiedEventHint(value string) string {
	switch value {
	case "check_run", "workflow_job", "workflow_run", "status", "issue_comment", "pull_request_review", "ping":
		return value
	default:
		return "other"
	}
}

func webhookBodyReadFailureReason(err error) string {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return "too_large"
	}
	var netErr net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF):
		return "truncated"
	case errors.Is(err, io.ErrClosedPipe), errors.Is(err, net.ErrClosed):
		return "closed"
	default:
		return "other"
	}
}

func recordWebhookBodyReadFailure(req *http.Request, err error, received int, duration time.Duration) {
	reason := webhookBodyReadFailureReason(err)
	event := unverifiedEventHint(req.Header.Get(GitHubEventHeader))
	registry := metrics.GetRegistry()
	registry.WebhookBodyReadFailuresTotal.WithLabelValues(reason, event).Inc()
	registry.WebhookBodyReadDurationSeconds.WithLabelValues("failure").Observe(duration.Seconds())
	fields := []zap.Field{
		zap.String("stage", "pre_hmac_body_read"),
		zap.String("reason", reason),
		zap.String("unverified_event_hint", event),
		zap.Int("bytes_read", received),
		zap.Int64("declared_content_length", req.ContentLength),
		zap.Int64("elapsed_ms", duration.Milliseconds()),
		zap.Bool("request_context_done", req.Context().Err() != nil),
	}
	if hint := unverifiedDeliveryHint(req.Header.Get(GitHubDeliveryHeader)); hint != "" {
		fields = append(fields, zap.String("unverified_delivery_hint", hint))
	}
	// Do not emit request data, arbitrary headers, peer addressing, or raw
	// transport error strings. These are operational hints, not receipts.
	logger.Logger.Error("Error reading request body", fields...)
}
