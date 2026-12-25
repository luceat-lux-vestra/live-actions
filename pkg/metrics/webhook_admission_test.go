package metrics

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestAdmissionCollectorOneSnapshotPerScrape(t *testing.T) {
	count := 0
	fail := false
	r := prometheus.NewRegistry()
	r.MustRegister(newAdmissionUsageCollector(func(ctx context.Context) (WebhookAdmissionSample, error) {
		count++
		_, hasDeadline := ctx.Deadline()
		require.True(t, hasDeadline)
		if fail {
			return WebhookAdmissionSample{}, errors.New("fixture db error")
		}
		return WebhookAdmissionSample{PendingRows: 2, PendingPayloadBytes: 12, FailedRows: 3, FailedPayloadBytes: 22, ManagedFailedPayloadBytes: 10, LegacyFailedPayloadBytes: 12, ManagedFailedPayloadByteLimit: 64, Failures: []WebhookFailureSample{{Reason: "permanent_processing_failure", Disposition: "retained", Rows: 1}, {Reason: "legacy_unknown", Disposition: "legacy_untouched", Rows: 2}}}, nil
	}))
	families, err := r.Gather()
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.Len(t, families, 5)
	values := map[string]float64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			key := f.GetName()
			if len(m.GetLabel()) > 0 {
				for _, label := range m.GetLabel() {
					key += ":" + label.GetValue()
				}
			}
			values[key] = m.GetGauge().GetValue()
		}
	}
	require.Equal(t, float64(1), values["live_actions_webhook_admission_usage_available"])
	require.Equal(t, float64(2), values["live_actions_webhook_admission_usage_rows:pending"])
	require.Equal(t, float64(3), values["live_actions_webhook_admission_usage_rows:failed"])
	require.Equal(t, float64(12), values["live_actions_webhook_admission_usage_payload_bytes:pending"])
	require.Equal(t, float64(22), values["live_actions_webhook_admission_usage_payload_bytes:failed"])
	require.Equal(t, float64(10), values["live_actions_webhook_admission_usage_payload_bytes:managed_failed"])
	require.Equal(t, float64(12), values["live_actions_webhook_admission_usage_payload_bytes:legacy_failed"])
	require.Equal(t, float64(64), values["live_actions_webhook_managed_failed_payload_byte_limit"])
	require.Equal(t, float64(1), values["live_actions_webhook_terminal_failure_rows:retained:permanent_processing_failure"])
	require.Equal(t, float64(2), values["live_actions_webhook_terminal_failure_rows:legacy_untouched:legacy_unknown"])

	fail = true
	families, err = r.Gather()
	require.NoError(t, err)
	require.Equal(t, 2, count)
	require.Len(t, families, 1)
	require.Equal(t, "live_actions_webhook_admission_usage_available", families[0].GetName())
	require.Zero(t, families[0].GetMetric()[0].GetGauge().GetValue())
}

func TestRegisterWebhookAdmissionUsageReportsDuplicates(t *testing.T) {
	r := prometheus.NewRegistry()
	original := func(context.Context) (WebhookAdmissionSample, error) {
		return WebhookAdmissionSample{PendingRows: 1}, nil
	}
	var replacementCalls atomic.Int32
	replacement := func(context.Context) (WebhookAdmissionSample, error) {
		replacementCalls.Add(1)
		return WebhookAdmissionSample{PendingRows: 99}, nil
	}
	require.NoError(t, registerWebhookAdmissionUsage(r, original))
	var duplicate prometheus.AlreadyRegisteredError
	err := registerWebhookAdmissionUsage(r, replacement)
	require.ErrorAs(t, err, &duplicate)
	require.Contains(t, err.Error(), "register durable webhook admission metrics")
	families, err := r.Gather()
	require.NoError(t, err)
	require.NotEmpty(t, families)
	require.Zero(t, replacementCalls.Load())
}

func TestRegisterWebhookAdmissionUsageReportsDescriptorConflicts(t *testing.T) {
	r := prometheus.NewRegistry()
	r.MustRegister(prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "live_actions_webhook_admission_usage_available", Help: "conflicting help",
	}))
	err := registerWebhookAdmissionUsage(r, func(context.Context) (WebhookAdmissionSample, error) {
		return WebhookAdmissionSample{}, nil
	})
	require.Error(t, err)
	var duplicate prometheus.AlreadyRegisteredError
	require.False(t, errors.As(err, &duplicate), "descriptor conflict is distinguishable from exact duplicate")
	require.Contains(t, err.Error(), "register durable webhook admission metrics")
}
