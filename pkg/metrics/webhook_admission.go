package metrics

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// WebhookAdmissionSample is one consistent durable usage observation.
// Bytes count payload data, not physical SQLite disk usage.
type WebhookAdmissionSample struct {
	PendingRows, PendingPayloadBytes                    int64
	FailedRows, FailedPayloadBytes                      int64
	ManagedFailedPayloadBytes, LegacyFailedPayloadBytes int64
	ManagedFailedPayloadByteLimit                       int64
	Failures                                            []WebhookFailureSample
}

type WebhookFailureSample struct {
	Reason, Disposition string
	Rows                int64
}

type admissionUsageCollector struct {
	read                                                  func(context.Context) (WebhookAdmissionSample, error)
	rows, bytes, available, failedLimit, terminalFailures *prometheus.Desc
}

func newAdmissionUsageCollector(read func(context.Context) (WebhookAdmissionSample, error)) *admissionUsageCollector {
	return &admissionUsageCollector{
		read:             read,
		rows:             prometheus.NewDesc("live_actions_webhook_admission_usage_rows", "Durable webhook rows in pending or failed state", []string{"state"}, nil),
		bytes:            prometheus.NewDesc("live_actions_webhook_admission_usage_payload_bytes", "Retained durable webhook payload bytes, excluding SQLite overhead", []string{"state"}, nil),
		failedLimit:      prometheus.NewDesc("live_actions_webhook_managed_failed_payload_byte_limit", "Logical byte budget for newly managed terminal failed raw evidence", nil, nil),
		terminalFailures: prometheus.NewDesc("live_actions_webhook_terminal_failure_rows", "Durable terminal failure metadata by bounded reason and payload disposition", []string{"reason", "disposition"}, nil),
		available:        prometheus.NewDesc("live_actions_webhook_admission_usage_available", "Whether durable webhook usage could be read", nil, nil),
	}
}
func (c *admissionUsageCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.rows
	ch <- c.bytes
	ch <- c.available
	ch <- c.failedLimit
	ch <- c.terminalFailures
}
func (c *admissionUsageCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	u, err := c.read(ctx)
	if err != nil {
		// Do not expose stale zeroes or raw database errors as metrics.
		ch <- prometheus.MustNewConstMetric(c.available, prometheus.GaugeValue, 0)
		return
	}
	ch <- prometheus.MustNewConstMetric(c.available, prometheus.GaugeValue, 1)
	ch <- prometheus.MustNewConstMetric(c.rows, prometheus.GaugeValue, float64(u.PendingRows), "pending")
	ch <- prometheus.MustNewConstMetric(c.rows, prometheus.GaugeValue, float64(u.FailedRows), "failed")
	ch <- prometheus.MustNewConstMetric(c.bytes, prometheus.GaugeValue, float64(u.PendingPayloadBytes), "pending")
	ch <- prometheus.MustNewConstMetric(c.bytes, prometheus.GaugeValue, float64(u.FailedPayloadBytes), "failed")
	ch <- prometheus.MustNewConstMetric(c.bytes, prometheus.GaugeValue, float64(u.ManagedFailedPayloadBytes), "managed_failed")
	ch <- prometheus.MustNewConstMetric(c.bytes, prometheus.GaugeValue, float64(u.LegacyFailedPayloadBytes), "legacy_failed")
	ch <- prometheus.MustNewConstMetric(c.failedLimit, prometheus.GaugeValue, float64(u.ManagedFailedPayloadByteLimit))
	for _, f := range u.Failures {
		ch <- prometheus.MustNewConstMetric(c.terminalFailures, prometheus.GaugeValue, float64(f.Rows), f.Reason, f.Disposition)
	}
}

// RegisterWebhookAdmissionUsage obtains one consistent read per scrape.
// A duplicate collector may still point at the previous database; return the
// registration error rather than silently serving stale or missing metrics.
func (r *Registry) RegisterWebhookAdmissionUsage(read func(context.Context) (WebhookAdmissionSample, error)) error {
	return registerWebhookAdmissionUsage(prometheus.DefaultRegisterer, read)
}

func registerWebhookAdmissionUsage(registerer prometheus.Registerer, read func(context.Context) (WebhookAdmissionSample, error)) error {
	if err := registerer.Register(newAdmissionUsageCollector(read)); err != nil {
		return fmt.Errorf("register durable webhook admission metrics: %w", err)
	}
	return nil
}
