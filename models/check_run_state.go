package models

import "time"

// CheckRunState describes the best available webhook evidence for a check.
// It is not a live query of the provider. LastReceivedAt is a receipt time,
// not a provider heartbeat; OrderingUncertain flags competing observations
// whose lifecycle order cannot be established from native timestamps.
type CheckRunState struct {
	Observation       CheckRunObservation `json:"observation"`
	LastReceivedAt    time.Time           `json:"last_received_at"`
	OrderingUncertain bool                `json:"ordering_uncertain"`
}
