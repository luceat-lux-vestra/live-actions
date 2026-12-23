package services

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
)

// externalCheckFailure carries an operator-safe category and lookup stage.
// The wrapped transport error is available for budget/rate-limit control, but
// its potentially sensitive URL or raw message is never emitted to logs.
type externalCheckFailure struct {
	kind, stage string
	cause       error
}

func (e *externalCheckFailure) Error() string { return e.kind }
func (e *externalCheckFailure) Unwrap() error { return e.cause }

func externalCheckFailureKind(err error) (kind, stage string, httpStatus int) {
	kind = "verification_failed"
	var failure *externalCheckFailure
	if errors.As(err, &failure) {
		kind, stage = failure.kind, failure.stage
	}
	var responseError *reconciliationHTTPError
	if errors.As(err, &responseError) {
		kind, httpStatus = "github_api_http_error", responseError.status
	}
	return kind, stage, httpStatus
}

// A canonical repository name is data, never a URL. Validate both segments
// before constructing a path on the reconciler's configured API origin.
func externalCheckRepositoryNamePath(fullName string) (string, bool) {
	parts := strings.Split(fullName, "/")
	if len(parts) != 2 || !repositorySegment.MatchString(parts[0]) || !repositorySegment.MatchString(parts[1]) ||
		parts[0] == "." || parts[0] == ".." || parts[1] == "." || parts[1] == ".." {
		return "", false
	}
	return "/repos/" + parts[0] + "/" + parts[1], true
}

// externalCheckRepositoryPath uses the observed stable repository identity,
// never the provider's details URL. Unknown and recognized native Actions
// identities are deliberately ineligible in this first external-only adapter.
func (r *RunReconciler) externalCheckRepositoryPath(state models.CheckRunState) (string, error) {
	event := state.Observation.Event
	check := event.CheckRun
	if state.FirstObservationID <= 0 || state.Observation.ID < state.FirstObservationID ||
		state.Observation.ReceivedAt.IsZero() || state.LastReceivedAt.Before(state.Observation.ReceivedAt) ||
		state.OrderingUncertain || event.Repository.ID <= 0 || check.ID <= 0 || check.App == nil || check.App.ID <= 0 ||
		!models.ValidExternalCheckVerificationStatus(check.Status) || check.Status == "completed" || len(check.HeadSHA) != 40 ||
		!models.ValidExternalCheckVerificationTimestamp(check.StartedAt) || check.CompletedAt != nil || check.Conclusion != "" {
		return "", &externalCheckFailure{kind: "ineligible_observation"}
	}
	if _, err := hex.DecodeString(check.HeadSHA); err != nil {
		return "", &externalCheckFailure{kind: "invalid_observed_head_sha"}
	}
	if r.host == "github.com" && check.App.Slug == "github-actions" && check.App.Owner != nil && check.App.Owner.Login == "github" {
		return "", &externalCheckFailure{kind: "native_actions_check"}
	}
	path, ok := externalCheckRepositoryNamePath(event.Repository.FullName)
	if !ok {
		return "", &externalCheckFailure{kind: "invalid_observed_repository"}
	}
	return path, nil
}

// verifyExternalCheck reuses the bounded, same-origin GET client and shared
// rate-limit state of native reconciliation. It returns a separate snapshot
// only after matching both the repository and check identities. This adapter
// is scheduler-independent. Only its separate verification store may
// persist the result. Explicit configuration requires Checks read permission
// in addition to the existing read-only reconciliation scope.
func (r *RunReconciler) verifyExternalCheck(ctx context.Context, candidate database.ExternalCheckVerificationCandidate, client *http.Client) (models.ExternalCheckVerification, error) {
	var result models.ExternalCheckVerification
	state := candidate.State
	if candidate.Revision != state.ObservationRevision || candidate.Revision < state.Observation.ID || candidate.Revision <= 0 {
		return result, &externalCheckFailure{kind: "invalid_observation_revision"}
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if time.Now().Before(r.retryAt) {
		return result, &externalCheckFailure{kind: "shared_backoff_active"}
	}
	repoPath, err := r.externalCheckRepositoryPath(state)
	if err != nil {
		return result, err
	}
	event := state.Observation.Event
	body, err := r.fetchReconciliationWithClient(ctx, client, r.apiBase+repoPath)
	if err != nil {
		return result, &externalCheckFailure{kind: "lookup_failed", stage: "repository", cause: err}
	}
	var repository models.CheckRepository
	if err := json.Unmarshal(body, &repository); err != nil {
		return result, &externalCheckFailure{kind: "invalid_repository_response", stage: "repository"}
	}
	if repository.ID != event.Repository.ID {
		return result, &externalCheckFailure{kind: "repository_identity_mismatch", stage: "repository"}
	}
	// A same-origin redirect may lead to a renamed/transferred repository.
	// Stable ID binds the response; use its validated current name for the
	// check endpoint and require the response link to match that canonical path.
	canonicalRepoPath, ok := externalCheckRepositoryNamePath(repository.FullName)
	if !ok {
		return result, &externalCheckFailure{kind: "invalid_canonical_repository", stage: "repository"}
	}
	endpoint := r.apiBase + canonicalRepoPath + "/check-runs/" + strconv.FormatInt(event.CheckRun.ID, 10)
	body, err = r.fetchReconciliationWithClient(ctx, client, endpoint)
	if err != nil {
		return result, &externalCheckFailure{kind: "lookup_failed", stage: "check", cause: err}
	}
	var response struct {
		models.CheckRun
		URL string `json:"url"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return result, &externalCheckFailure{kind: "invalid_check_response", stage: "check"}
	}
	check := response.CheckRun
	returnedURL, returnedErr := url.Parse(response.URL)
	expectedURL, expectedErr := url.Parse(endpoint)
	if returnedErr != nil || expectedErr != nil || returnedURL.Scheme != "https" ||
		returnedURL.User != nil || returnedURL.RawQuery != "" || returnedURL.Fragment != "" ||
		normalizeReconciliationHost(returnedURL) != normalizeReconciliationHost(expectedURL) ||
		!strings.EqualFold(returnedURL.EscapedPath(), expectedURL.EscapedPath()) {
		return result, &externalCheckFailure{kind: "check_repository_link_mismatch", stage: "check"}
	}
	if check.ID != event.CheckRun.ID || check.App == nil || check.App.ID != event.CheckRun.App.ID ||
		!strings.EqualFold(check.HeadSHA, event.CheckRun.HeadSHA) {
		return result, &externalCheckFailure{kind: "check_identity_mismatch", stage: "check"}
	}
	if event.CheckRun.StartedAt != nil &&
		((check.StartedAt != nil && check.StartedAt.Before(*event.CheckRun.StartedAt)) ||
			(check.CompletedAt != nil && check.CompletedAt.Before(*event.CheckRun.StartedAt))) {
		return result, &externalCheckFailure{kind: "check_time_regression", stage: "check"}
	}
	verification := models.ExternalCheckVerification{
		RepositoryID: repository.ID, CheckRunID: check.ID, AppID: check.App.ID, HeadSHA: check.HeadSHA,
		FirstObservation: state.FirstObservationID, ObservationID: state.Observation.ID, ObservationRevision: candidate.Revision,
		LastReceivedAt: state.LastReceivedAt, VerifiedAt: time.Now().UTC(),
		Status: check.Status, Conclusion: check.Conclusion, StartedAt: check.StartedAt, CompletedAt: check.CompletedAt,
	}
	if err := verification.Validate(); err != nil {
		return result, &externalCheckFailure{kind: "invalid_verification_snapshot", stage: "check"}
	}
	return verification, nil
}
