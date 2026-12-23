package models

import (
	"encoding/hex"
	"fmt"
	"time"
)

// ExternalCheckVerification is a GitHub API snapshot, not a provider heartbeat,
// webhook, native job, or historical completion. ObservationRevision is the
// monotonic maximum retained observation ID in the check identity at selection.
type ExternalCheckVerification struct {
	RepositoryID        int64      `json:"repository_id"`
	CheckRunID          int64      `json:"check_run_id"`
	AppID               int64      `json:"app_id"`
	HeadSHA             string     `json:"head_sha"`
	FirstObservation    int64      `json:"first_observation_id"`
	ObservationID       int64      `json:"observation_id"`
	ObservationRevision int64      `json:"observation_revision"`
	LastReceivedAt      time.Time  `json:"last_received_at"`
	VerifiedAt          time.Time  `json:"verified_at"`
	Status              string     `json:"status"`
	Conclusion          string     `json:"conclusion"`
	StartedAt           *time.Time `json:"started_at"`
	CompletedAt         *time.Time `json:"completed_at"`
}

// ValidExternalCheckVerificationStatus limits verified states to recognized
// GitHub values. The raw webhook model still retains unclassified values.
func ValidExternalCheckVerificationStatus(status string) bool {
	switch status {
	case "queued", "waiting", "requested", "pending", "in_progress", "completed":
		return true
	default:
		return false
	}
}

func validExternalCheckVerificationConclusion(conclusion string) bool {
	switch conclusion {
	case "action_required", "cancelled", "failure", "neutral", "success", "skipped", "stale", "timed_out", "startup_failure":
		return true
	default:
		return false
	}
}

func ValidExternalCheckVerificationTimestamp(stamp *time.Time) bool {
	return validExternalTimestamp(stamp) && (stamp == nil || !stamp.IsZero())
}

// Validate rejects contradictory or partial API evidence before it can be
// published or persisted. Source identity and revision CAS are checked by the
// service and the store; this checks intrinsic snapshot invariants.
func (v ExternalCheckVerification) Validate() error {
	if v.RepositoryID <= 0 || v.CheckRunID <= 0 || v.AppID <= 0 ||
		v.FirstObservation <= 0 || v.ObservationID < v.FirstObservation ||
		v.ObservationRevision < v.ObservationID ||
		len(v.HeadSHA) != 40 || !ValidExternalCheckVerificationTimestamp(&v.LastReceivedAt) ||
		!ValidExternalCheckVerificationTimestamp(&v.VerifiedAt) || v.VerifiedAt.Before(v.LastReceivedAt) ||
		!ValidExternalCheckVerificationStatus(v.Status) ||
		!ValidExternalCheckVerificationTimestamp(v.StartedAt) || !ValidExternalCheckVerificationTimestamp(v.CompletedAt) ||
		(v.StartedAt != nil && v.CompletedAt != nil && v.CompletedAt.Before(*v.StartedAt)) {
		return fmt.Errorf("invalid external verification snapshot")
	}
	if _, err := hex.DecodeString(v.HeadSHA); err != nil {
		return fmt.Errorf("invalid external verification head SHA")
	}
	if v.Status == "completed" {
		if !validExternalCheckVerificationConclusion(v.Conclusion) || v.CompletedAt == nil {
			return fmt.Errorf("completed external verification requires a native conclusion and completion timestamp")
		}
	} else if v.Conclusion != "" || v.CompletedAt != nil {
		return fmt.Errorf("nonterminal external verification contains terminal evidence")
	}
	return nil
}
