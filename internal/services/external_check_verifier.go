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
	"github.com/gateixeira/live-actions/pkg/logger"
	"go.uber.org/zap"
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
	return r.verifyExternalCheckSnapshot(ctx, candidate, client, false)
}

func (r *RunReconciler) verifyExternalCheckSnapshot(ctx context.Context, candidate database.ExternalCheckVerificationCandidate, client *http.Client, includePRScope bool) (models.ExternalCheckVerification, error) {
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
	if includePRScope && verification.Status != "completed" {
		// A missing or denied PR lookup is never proof of current activity.
		prs, complete, scopeErr := r.lookupCheckPullRequests(ctx, client, canonicalRepoPath, verification)
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		if errors.Is(scopeErr, errExternalCheckBudget) || time.Now().Before(r.retryAt) {
			return result, scopeErr
		}
		verification.PRScope = "unknown"
		if scopeErr == nil {
			scope, assessErr := models.AssessExternalCheckPRScope(repository.ID, check.HeadSHA, prs, complete)
			if assessErr == nil {
				verification.PRScope, verification.PullRequests, verification.PRListComplete = scope, prs, complete
			} else {
				scopeErr = &externalCheckFailure{kind: "invalid_pull_request_association", stage: "pull_requests"}
			}
		}
		if scopeErr != nil {
			// Preserve the valid check snapshot, but do not lose the operator-safe
			// permission/transport diagnostic for the unknown association.
			kind, stage, status := externalCheckFailureKind(scopeErr)
			if stage == "" {
				stage = "pull_requests"
			}
			fields := []zap.Field{zap.Int64("repository_id", repository.ID), zap.Int64("check_run_id", check.ID), zap.String("reason", kind), zap.String("stage", stage)}
			if status != 0 {
				fields = append(fields, zap.Int("http_status", status))
			}
			logger.Logger.Warn("External check PR scope unavailable", fields...)
		}
		// Keep the earlier check snapshot time as a conservative freshness bound.
	}
	if err := verification.Validate(); err != nil {
		return result, &externalCheckFailure{kind: "invalid_verification_snapshot", stage: "check"}
	}
	return verification, nil
}

// Pull request association is a bounded, same-origin read, independent of the
// check-run payload's often-empty pull_requests list. A full first page proves
// positive current membership only, never absence or exclusive obsolescence.
func (r *RunReconciler) lookupCheckPullRequests(ctx context.Context, client *http.Client, repoPath string, v models.ExternalCheckVerification) ([]models.ExternalCheckPullRequest, bool, error) {
	limit := strconv.Itoa(models.MaxExternalCheckPullRequests)
	associated, complete, err := r.fetchCheckPRPage(ctx, client, r.apiBase+repoPath+"/commits/"+v.HeadSHA+"/pulls?per_page="+limit)
	if err != nil {
		return nil, false, err
	}
	scope, err := models.AssessExternalCheckPRScope(v.RepositoryID, v.HeadSHA, associated, complete)
	if err != nil {
		return nil, false, err
	}
	if scope == "current_open_head" {
		return associated, complete, nil
	}

	// The commit-associated endpoint can omit open PRs for a commit already
	// on the default branch (GitHub REST commits documentation). A negative
	// association page is not sufficient to infer obsolete/current absence.
	open, openComplete, err := r.fetchCheckPRPage(ctx, client, r.apiBase+repoPath+"/pulls?state=open&per_page="+limit)
	if err != nil {
		return nil, false, err
	}
	if _, err := models.AssessExternalCheckPRScope(v.RepositoryID, v.HeadSHA, open, openComplete); err != nil {
		return nil, false, err
	}
	for _, pr := range open {
		if pr.State != "open" {
			return nil, false, &externalCheckFailure{kind: "invalid_open_pull_request_response", stage: "pull_requests"}
		}
	}
	for _, pr := range open {
		if strings.EqualFold(pr.HeadSHA, v.HeadSHA) {
			// Positive proof is sufficient regardless of pagination. Retain
			// the exact current head evidence without inventing association.
			return []models.ExternalCheckPullRequest{pr}, false, nil
		}
	}
	// Obsolete can be inferred only with a complete negative open-head scan
	// and a complete nonempty associated PR page. No pagination is followed.
	return associated, complete && openComplete, nil
}

func (r *RunReconciler) fetchCheckPRPage(ctx context.Context, client *http.Client, endpoint string) ([]models.ExternalCheckPullRequest, bool, error) {
	body, hasPagination, err := r.fetchReconciliationResponse(ctx, client, endpoint)
	if err != nil {
		return nil, false, &externalCheckFailure{kind: "lookup_failed", stage: "pull_requests", cause: err}
	}
	var response []struct {
		Number   int64           `json:"number"`
		State    string          `json:"state"`
		MergedAt json.RawMessage `json:"merged_at"`
		Base     struct {
			Repo struct {
				ID int64 `json:"id"`
			} `json:"repo"`
		} `json:"base"`
		Head struct {
			SHA string `json:"sha"`
		} `json:"head"`
	}
	if err := json.Unmarshal(body, &response); err != nil || response == nil || len(response) > models.MaxExternalCheckPullRequests {
		return nil, false, &externalCheckFailure{kind: "invalid_pull_request_response", stage: "pull_requests"}
	}
	prs := make([]models.ExternalCheckPullRequest, 0, len(response))
	for _, pr := range response {
		var mergedAt *time.Time
		// A closed PR response with an omitted merged_at is not equivalent
		// to an explicit null (not merged). Preserve field presence in the
		// snapshot so later reads cannot turn ambiguous scope into obsolete.
		known := len(pr.MergedAt) != 0
		if known && json.Unmarshal(pr.MergedAt, &mergedAt) != nil {
			return nil, false, &externalCheckFailure{kind: "invalid_pull_request_merge_state", stage: "pull_requests"}
		}
		prs = append(prs, models.ExternalCheckPullRequest{Number: pr.Number, RepositoryID: pr.Base.Repo.ID, State: pr.State, HeadSHA: pr.Head.SHA, MergedAt: mergedAt, MergeStateKnown: known})
	}
	return prs, !hasPagination && len(response) < models.MaxExternalCheckPullRequests, nil
}
