package handlers

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// Read the actual scrape-facing counter rather than sharing the production
// reason classifier. Only fixed literal outcomes supplied by test oracles.
func ciObservationValue(t *testing.T, mode, outcome string) float64 {
	t.Helper()
	value, err := readCIObservation(mode, outcome)
	require.NoError(t, err)
	return value
}

func readCIObservation(mode, outcome string) (float64, error) {
	var m dto.Metric
	if err := metrics.GetRegistry().CICompletionObservationsTotal.WithLabelValues(mode, outcome).Write(&m); err != nil {
		return 0, err
	}
	if m.Counter == nil {
		return 0, errors.New("CI observation is not a counter")
	}
	return m.GetCounter().GetValue(), nil
}

func ciObservedEvent(id int64, at time.Time) *models.OrderedEvent {
	event := ciTestEvent(id, 1, fmt.Sprintf("live-observation-%d", id), "completed", "completed", "success", at)
	return &models.OrderedEvent{EventType: "workflow_run", RawPayload: []byte(event.payload), Persisted: true,
		Sequence: models.EventSequence{DeliveryID: event.delivery, ReceivedAt: at}}
}

func TestCICompletionObservesRefusalPanicErrorAndAcknowledgementWithoutRetry(t *testing.T) {
	cases := []struct {
		name, expected            string
		proof, deliver            bool
		proofPanic, deliveryPanic bool
	}{
		{name: "proof refused", expected: "proof_refused"},
		{name: "proof panic", expected: "adapter_panic", proofPanic: true},
		{name: "delivery panic", expected: "adapter_panic", proof: true, deliver: true, deliveryPanic: true},
		{name: "delivery error", expected: "handoff_error", proof: true, deliver: true},
		{name: "handoff acknowledgement", expected: "handoff_acknowledged", proof: true, deliver: true},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Now().UTC().Truncate(time.Second)
			before := ciObservationValue(t, "enabled", tc.expected)
			reservations := ciObservationValue(t, "enabled", "reserved")
			var proofCalls, deliveryCalls atomic.Int32
			d, err := newCICompletionDispatcher(CICompletionOptions{Owner: "owner", ActivatedAt: at.Add(-time.Minute),
				ProveLiveDelivery: func(context.Context, CICompletionOrigin) bool {
					proofCalls.Add(1)
					if tc.proofPanic {
						panic("private-proof-error-marker")
					}
					return tc.proof
				}, Deliver: func(context.Context, CICompletionCandidate) error {
					deliveryCalls.Add(1)
					if tc.deliveryPanic {
						panic("private-delivery-error-marker")
					}
					if tc.expected == "handoff_error" {
						return errors.New("private-handoff-error-marker")
					}
					return nil
				}}, time.Now)
			require.NoError(t, err)
			t.Cleanup(func() {
				d.stop()
				select {
				case <-d.done:
				case <-time.After(time.Second):
					t.Error("dispatcher did not stop")
				}
			})
			e := ciObservedEvent(int64(600+i), at)
			a := d.prepare(e, d.ingressGeneration())
			require.NotNil(t, a)
			d.finish(a, database.AdmissionNew, nil)
			require.Same(t, a, d.claim(e))
			d.enqueue(a)
			d.enqueue(a) // same marker cannot replace success with a duplicate outcome
			require.Eventually(t, func() bool { v, e := readCIObservation("enabled", tc.expected); return e == nil && v == before+1 }, time.Second, time.Millisecond)
			require.Equal(t, reservations+1, ciObservationValue(t, "enabled", "reserved"))
			require.EqualValues(t, 1, proofCalls.Load())
			if tc.deliver {
				require.EqualValues(t, 1, deliveryCalls.Load())
			} else {
				require.Zero(t, deliveryCalls.Load())
			}
			require.Nil(t, d.claim(e))
			assertBoundedCIObservationLabels(t)
		})
	}
}

// Verify the scrape-facing metric schema independently of dispatcher outcomes.
func assertBoundedCIObservationLabels(t *testing.T) {
	t.Helper()
	// Registration/labels only, never panic/error text, event fields or IDs.
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	found := false
	allowed := []string{"reserved", "pending_capacity", "duplicate", "malformed_delivery", "ambiguous_headers", "provider_clock_lead_exceeded", "admission_failed", "not_new_admission", "provisional_race", "invalidated_or_expired", "identity_mismatch", "native_error", "receipt_error", "no_new_terminal_mutation", "claim_capacity", "queue_full", "response_timeout", "proof_refused", "handoff_error", "adapter_panic", "attestation_proved", "native_receipt_validated", "handoff_acknowledged"}
	for _, f := range families {
		if f.GetName() != "live_actions_ci_completion_observations_total" {
			continue
		}
		found = true
		modes := []string{"enabled", "attest", "native_enabled", "native_attest"}
		require.LessOrEqual(t, len(f.Metric), len(modes)*len(allowed))
		for _, m := range f.Metric {
			require.Len(t, m.Label, 2)
			for _, l := range m.Label {
				switch l.GetName() {
				case "mode":
					require.Contains(t, modes, l.GetValue())
				case "outcome":
					require.Contains(t, allowed, l.GetValue())
				default:
					t.Fatalf("unbounded label %s", l.GetName())
				}
			}
		}
	}
	require.True(t, found)
}

func TestCICompletionCanaryReservationDistinguishesUnseenAndInconclusive(t *testing.T) {
	for _, outcome := range []string{"not_new_admission", "admission_failed", "provisional_race", "invalidated_or_expired"} {
		t.Run(outcome, func(t *testing.T) {
			at := time.Now().UTC().Truncate(time.Second)
			reserved := ciObservationValue(t, "attest", "reserved")
			terminal := ciObservationValue(t, "attest", outcome)
			proved := ciObservationValue(t, "attest", "attestation_proved")
			var calls atomic.Int32
			d, err := newCICompletionDispatcher(CICompletionOptions{Owner: "owner", ActivatedAt: at.Add(-time.Minute), RequireProviderReceipt: true, CanaryRepositoryID: "9223372036854775807",
				ProveLiveDelivery: func(context.Context, CICompletionOrigin) bool { calls.Add(1); return true }, Deliver: func(context.Context, CICompletionCandidate) error { calls.Add(1); return nil }}, time.Now)
			require.NoError(t, err)
			t.Cleanup(func() {
				d.stop()
				select {
				case <-d.done:
				case <-time.After(time.Second):
					t.Error("dispatcher did not stop")
				}
			})
			e := ciObservedEvent(700, at)
			require.Equal(t, reserved, ciObservationValue(t, "attest", "reserved"))
			a := d.prepare(e, d.ingressGeneration(), newCIHTTPAttempt("1234"))
			require.NotNil(t, a)
			require.Equal(t, reserved+1, ciObservationValue(t, "attest", "reserved"))
			require.Equal(t, terminal, ciObservationValue(t, "attest", outcome))
			switch outcome {
			case "not_new_admission":
				d.finish(a, database.AdmissionProcessed, nil)
			case "admission_failed":
				d.finish(a, database.AdmissionNew, errors.New("private admission failed"))
			case "provisional_race":
				require.Nil(t, d.claim(e))
				d.finish(a, database.AdmissionNew, nil)
			case "invalidated_or_expired":
				d.setRecoveryMode(true)
				d.setRecoveryMode(false)
			}
			require.Equal(t, terminal+1, ciObservationValue(t, "attest", outcome))
			require.Nil(t, d.claim(e))
			require.Nil(t, d.prepare(ciObservedEvent(701, at), d.ingressGeneration(), newCIHTTPAttempt("1234")))
			require.Equal(t, reserved+1, ciObservationValue(t, "attest", "reserved"))
			d.stop()
			require.Equal(t, terminal+1, ciObservationValue(t, "attest", outcome))
			require.Equal(t, proved, ciObservationValue(t, "attest", "attestation_proved"))
			require.Zero(t, calls.Load())
		})
	}
}

func TestCICompletionCanaryResponseTimeoutAndStopWithoutProof(t *testing.T) {
	for _, tc := range []struct {
		name, expected string
		stop           bool
	}{
		{name: "response not recorded", expected: "response_timeout"},
		{name: "operator stops pending marker", expected: "invalidated_or_expired", stop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Now().UTC().Truncate(time.Second)
			reserved := ciObservationValue(t, "attest", "reserved")
			terminal := ciObservationValue(t, "attest", tc.expected)
			proved := ciObservationValue(t, "attest", "attestation_proved")
			var calls atomic.Int32
			d, err := newCICompletionDispatcher(CICompletionOptions{Owner: "owner", ActivatedAt: at.Add(-time.Minute), RequireProviderReceipt: true, CanaryRepositoryID: "9223372036854775807",
				ProveLiveDelivery: func(context.Context, CICompletionOrigin) bool { calls.Add(1); return true }, Deliver: func(context.Context, CICompletionCandidate) error { calls.Add(1); return nil }}, time.Now)
			require.NoError(t, err)
			t.Cleanup(func() {
				d.stop()
				select {
				case <-d.done:
				case <-time.After(time.Second):
					t.Error("dispatcher did not stop")
				}
			})
			e := ciObservedEvent(800, at)
			a := d.prepare(e, d.ingressGeneration(), newCIHTTPAttempt("1234"))
			require.NotNil(t, a)
			d.finish(a, database.AdmissionNew, nil)
			require.Same(t, a, d.claim(e))
			d.enqueue(a) // no HTTP response release; prove/send must never be called
			if tc.stop {
				d.stop()
			}
			require.Eventually(t, func() bool { v, e := readCIObservation("attest", tc.expected); return e == nil && v == terminal+1 }, 3*time.Second, time.Millisecond)
			require.Equal(t, reserved+1, ciObservationValue(t, "attest", "reserved"))
			require.Equal(t, proved, ciObservationValue(t, "attest", "attestation_proved"))
			require.Zero(t, calls.Load())
			d.stop()
			require.Equal(t, terminal+1, ciObservationValue(t, "attest", tc.expected))
		})
	}
}
