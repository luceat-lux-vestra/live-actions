package models

import (
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

// ExternalCheckVerification is a GitHub API snapshot, not a provider heartbeat,
// webhook, native job, or historical completion. ObservationRevision is the
// monotonic maximum retained observation ID in the check identity at selection.
type ExternalCheckVerification struct {
	RepositoryID        int64                      `json:"repository_id"`
	CheckRunID          int64                      `json:"check_run_id"`
	AppID               int64                      `json:"app_id"`
	HeadSHA             string                     `json:"head_sha"`
	FirstObservation    int64                      `json:"first_observation_id"`
	ObservationID       int64                      `json:"observation_id"`
	ObservationRevision int64                      `json:"observation_revision"`
	LastReceivedAt      time.Time                  `json:"last_received_at"`
	VerifiedAt          time.Time                  `json:"verified_at"`
	Status              string                     `json:"status"`
	Conclusion          string                     `json:"conclusion"`
	StartedAt           *time.Time                 `json:"started_at"`
	CompletedAt         *time.Time                 `json:"completed_at"`
	PRScope             string                     `json:"pr_scope,omitempty"`
	PRListComplete      bool                       `json:"pr_list_complete,omitempty"`
	PullRequests        []ExternalCheckPullRequest `json:"pull_requests,omitempty"`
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
	if v.PRScope != "" {
		scope, err := AssessExternalCheckPRScope(v.RepositoryID, v.HeadSHA, v.PullRequests, v.PRListComplete)
		if v.Status == "completed" || err != nil || scope != v.PRScope {
			return fmt.Errorf("invalid external pull request scope evidence")
		}
	} else if v.PRListComplete || len(v.PullRequests) != 0 {
		return fmt.Errorf("external pull request evidence lacks classification")
	}
	return nil
}

// A bounded API result establishes PR association at the snapshot time only.
// The check identity is counted once even if associated with multiple PRs.
type ExternalCheckPullRequest struct {
	Number          int64      `json:"number"`
	RepositoryID    int64      `json:"repository_id"`
	State           string     `json:"state"`
	HeadSHA         string     `json:"head_sha"`
	MergedAt        *time.Time `json:"merged_at,omitempty"`
	MergeStateKnown bool       `json:"merge_state_known,omitempty"`
}

const MaxExternalCheckPullRequests = 10

func AssessExternalCheckPRScope(repositoryID int64, headSHA string, prs []ExternalCheckPullRequest, complete bool) (string, error) {
	if len(prs) > MaxExternalCheckPullRequests || (complete && len(prs) == MaxExternalCheckPullRequests) {
		return "unknown", fmt.Errorf("invalid bounded pull request list")
	}
	seen := make(map[int64]bool)
	current := false
	merged := 0
	unknownClosed := false
	for _, pr := range prs {
		_, err := hex.DecodeString(pr.HeadSHA)
		if pr.Number <= 0 || seen[pr.Number] || pr.RepositoryID != repositoryID ||
			(pr.State != "open" && pr.State != "closed") || len(pr.HeadSHA) != 40 || err != nil ||
			!ValidExternalCheckVerificationTimestamp(pr.MergedAt) || (pr.MergedAt != nil && (pr.State != "closed" || !pr.MergeStateKnown)) {
			return "unknown", fmt.Errorf("invalid pull request association")
		}
		seen[pr.Number] = true
		if pr.MergedAt != nil {
			merged++
		}
		unknownClosed = unknownClosed || (pr.State == "closed" && !pr.MergeStateKnown)
		current = current || (pr.State == "open" && strings.EqualFold(pr.HeadSHA, headSHA))
	}
	if current {
		return "current_open_head", nil
	}
	if !complete || unknownClosed {
		return "unknown", nil
	}
	// GitHub associates a default-branch commit with the merged PR that
	// introduced it. This is not evidence that the check belonged to that PR.
	if len(prs) == 0 || merged == len(prs) {
		return "unassociated", nil
	}
	if merged > 0 {
		return "unknown", nil
	}
	return "obsolete", nil
}
