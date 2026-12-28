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

// Eligibility has two distinct parts: a consistent observed identity and
// a nonterminal check snapshot whose timing fields are well-formed.
func validExternalObservationIdentity(state models.CheckRunState) bool {
	event := state.Observation.Event
	check := event.CheckRun
	return !(state.FirstObservationID <= 0 || state.Observation.ID < state.FirstObservationID ||
		state.Observation.ReceivedAt.IsZero() || state.LastReceivedAt.Before(state.Observation.ReceivedAt) ||
		state.OrderingUncertain || event.Repository.ID <= 0 || check.ID <= 0 || check.App == nil || check.App.ID <= 0)
}

func validExternalObservedCheck(check models.CheckRun) bool {
	return !(!models.ValidExternalCheckVerificationStatus(check.Status) || check.Status == "completed" || len(check.HeadSHA) != 40 ||
		!models.ValidExternalCheckVerificationTimestamp(check.StartedAt) || check.CompletedAt != nil || check.Conclusion != "")
}

// externalCheckRepositoryPath uses the observed stable repository identity,
// never the provider's details URL. Unknown and recognized native Actions
// identities are deliberately ineligible in this first external-only adapter.
func (r *RunReconciler) externalCheckRepositoryPath(state models.CheckRunState) (string, error) {
	event := state.Observation.Event
	check := event.CheckRun
	if !validExternalObservationIdentity(state) || !validExternalObservedCheck(check) {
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

// Validate a candidate revision and resolve its observed repository before
// asking the verification cache for any API evidence.
func (r *RunReconciler) externalCheckCandidatePath(ctx context.Context, candidate database.ExternalCheckVerificationCandidate) (string, error) {
	state := candidate.State
	if candidate.Revision != state.ObservationRevision || candidate.Revision < state.Observation.ID || candidate.Revision <= 0 {
		return "", &externalCheckFailure{kind: "invalid_observation_revision"}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if r.externalTime().Before(r.retryAt) {
		return "", &externalCheckFailure{kind: "shared_backoff_active"}
	}
	repoPath, err := r.externalCheckRepositoryPath(state)
	if err != nil {
		return "", err
	}
	return repoPath, nil
}

func (r *RunReconciler) verifyExternalCheckSnapshot(ctx context.Context, candidate database.ExternalCheckVerificationCandidate, client *http.Client, includePRScope bool, sweepCaches ...*externalSweepCache) (models.ExternalCheckVerification, error) {
	var result models.ExternalCheckVerification
	state := candidate.State
	repoPath, err := r.externalCheckCandidatePath(ctx, candidate)
	if err != nil {
		return result, err
	}
	event := state.Observation.Event
	cache := newExternalSweepCache()
	if len(sweepCaches) == 1 && sweepCaches[0] != nil {
		cache = sweepCaches[0]
	}
	// The candidate may be a deferred/terminal one outside the registered
	// lane. It is known now, never retroactively before an existing cache page.
	revision := externalRevisionKey{event.Repository.ID, event.CheckRun.ID, candidate.Revision}
	cache.noteRevision(revision)
	repository, err := cache.repository(ctx, r, client, repoPath, event.Repository.ID)
	if err != nil {
		return result, err
	}
	canonicalRepoPath, _ := externalCheckRepositoryNamePath(repository.FullName)
	endpoint := r.apiBase + canonicalRepoPath + "/check-runs/" + strconv.FormatInt(event.CheckRun.ID, 10)
	response, err := cache.check(ctx, r, client, repoPath, canonicalRepoPath, repository.ID, event.CheckRun, revision)
	if err != nil {
		return result, err
	}
	if err := checkResponseMatches(response, event.CheckRun, endpoint); err != nil {
		return result, err
	}
	check := response.CheckRun
	verification := models.ExternalCheckVerification{
		RepositoryID: repository.ID, CheckRunID: check.ID, AppID: check.App.ID, HeadSHA: check.HeadSHA,
		FirstObservation: state.FirstObservationID, ObservationID: state.Observation.ID, ObservationRevision: candidate.Revision,
		LastReceivedAt: state.LastReceivedAt, VerifiedAt: response.verifiedAt,
		Status: check.Status, Conclusion: check.Conclusion, StartedAt: check.StartedAt, CompletedAt: check.CompletedAt,
	}
	if includePRScope && verification.Status != "completed" {
		if err := r.enrichExternalCheckPRScope(ctx, client, canonicalRepoPath, &verification, cache); err != nil {
			return result, err
		}
	}
	if err := verification.Validate(); err != nil {
		return result, &externalCheckFailure{kind: "invalid_verification_snapshot", stage: "check"}
	}
	return verification, nil
}

// enrichExternalCheckPRScope adds separate current-PR evidence to an already
// exact API check snapshot. Failure leaves scope unknown, not false absence.
func (r *RunReconciler) enrichExternalCheckPRScope(ctx context.Context, client *http.Client, repoPath string, verification *models.ExternalCheckVerification, cache *externalSweepCache) error {
	// A missing or denied PR lookup is never proof of current activity.
	prs, complete, scopeAt, scopeErr := r.lookupCheckPullRequestsCached(ctx, client, repoPath, *verification, cache)
	if !scopeAt.IsZero() && scopeAt.Before(verification.VerifiedAt) {
		verification.VerifiedAt = scopeAt
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if isExternalSweepBudgetError(scopeErr) {
		return scopeErr
	}
	if r.externalTime().Before(r.retryAt) {
		return &externalCheckFailure{kind: "shared_backoff_active", cause: scopeErr}
	}
	verification.PRScope = "unknown"
	if scopeErr == nil {
		scope, assessErr := models.AssessExternalCheckPRScope(verification.RepositoryID, verification.HeadSHA, prs, complete)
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
		fields := []zap.Field{zap.Int64("repository_id", verification.RepositoryID), zap.Int64("check_run_id", verification.CheckRunID), zap.String("reason", kind), zap.String("stage", stage)}
		if status != 0 {
			fields = append(fields, zap.Int("http_status", status))
		}
		logger.Logger.Warn("External check PR scope unavailable", fields...)
	}
	// Keep the earlier check snapshot time as a conservative freshness bound.

	return nil
}

// A preferred open-page lookup can settle positive evidence or a terminal
// lookup failure. An inconclusive page deliberately falls through to the
// association lookup; it is not an absence proof.
type preferredOpenPRResult struct {
	done bool
	prs  []models.ExternalCheckPullRequest
	at   time.Time
	err  error
}

func (r *RunReconciler) lookupPreferredOpenPR(ctx context.Context, client *http.Client, v models.ExternalCheckVerification, cache *externalSweepCache, revision externalRevisionKey, openEndpoint string) preferredOpenPRResult {
	if cache.preferOpenFirst(v.RepositoryID, openEndpoint) {
		open, complete, at, err := cache.pullRequests(ctx, r, client, revision, openEndpoint)
		if err != nil && (ctx.Err() != nil || isExternalSweepBudgetError(err) || r.externalTime().Before(r.retryAt)) {
			return preferredOpenPRResult{done: true, at: at, err: err}
		}
		if err == nil {
			if pr, ok, assessErr := findCurrentOpenPR(v, open, complete); assessErr == nil && ok {
				return preferredOpenPRResult{done: true, prs: []models.ExternalCheckPullRequest{pr}, at: at}
			}
		}
		// A missing, incomplete, denied or malformed open list does not
		// prove absence. The individual association may still prove current.
	}
	return preferredOpenPRResult{}
}

// lookupCheckPullRequestsCached performs a bounded, same-origin read, independent of the
// check-run payload's often-empty pull_requests list. A full first page proves
// positive current membership only, never absence or exclusive obsolescence.
func (r *RunReconciler) lookupCheckPullRequestsCached(ctx context.Context, client *http.Client, repoPath string, v models.ExternalCheckVerification, cache *externalSweepCache) ([]models.ExternalCheckPullRequest, bool, time.Time, error) {
	limit := strconv.Itoa(models.MaxExternalCheckPullRequests)
	revision := externalRevisionKey{v.RepositoryID, v.CheckRunID, v.ObservationRevision}
	openEndpoint := r.apiBase + repoPath + "/pulls?state=open&per_page=" + limit
	if preferred := r.lookupPreferredOpenPR(ctx, client, v, cache, revision, openEndpoint); preferred.done {
		return preferred.prs, false, preferred.at, preferred.err
	}
	associated, complete, at, err := cache.pullRequests(ctx, r, client, revision, r.apiBase+repoPath+"/commits/"+v.HeadSHA+"/pulls?per_page="+limit)
	if err != nil {
		return nil, false, at, err
	}
	scope, err := models.AssessExternalCheckPRScope(v.RepositoryID, v.HeadSHA, associated, complete)
	if err != nil {
		return nil, false, at, err
	}
	if scope == "current_open_head" {
		return associated, complete, at, nil
	}

	// The commit-associated endpoint can omit open PRs for a commit already
	// on the default branch (GitHub REST commits documentation). A negative
	// association page is not sufficient to infer obsolete/current absence.
	open, openComplete, openAt, err := cache.pullRequests(ctx, r, client, revision, openEndpoint)
	if !openAt.IsZero() && openAt.Before(at) {
		at = openAt
	}
	if err != nil {
		return nil, false, at, err
	}
	pr, current, err := findCurrentOpenPR(v, open, openComplete)
	if err != nil {
		return nil, false, at, err
	}
	if current {
		// Positive proof is sufficient regardless of pagination.
		return []models.ExternalCheckPullRequest{pr}, false, at, nil
	}
	// Obsolete can be inferred only with a complete negative open-head scan
	// and a complete nonempty associated PR page. No pagination is followed.
	return associated, complete && openComplete, at, nil
}

// findCurrentOpenPR validates an open-only API page before matching an exact
// head. A missing match is never a negative association proof by itself.
func findCurrentOpenPR(v models.ExternalCheckVerification, open []models.ExternalCheckPullRequest, complete bool) (models.ExternalCheckPullRequest, bool, error) {
	var result models.ExternalCheckPullRequest
	if _, err := models.AssessExternalCheckPRScope(v.RepositoryID, v.HeadSHA, open, complete); err != nil {
		return result, false, err
	}
	for _, pr := range open {
		if pr.State != "open" {
			return result, false, &externalCheckFailure{kind: "invalid_open_pull_request_response", stage: "pull_requests"}
		}
	}
	for _, pr := range open {
		if strings.EqualFold(pr.HeadSHA, v.HeadSHA) {
			return pr, true, nil
		}
	}
	return result, false, nil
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

// A response must retain the same canonical repository link as the request.
func externalCheckResponseURLMatches(returned, endpoint string) bool {
	returnedURL, returnedErr := url.Parse(returned)
	expectedURL, expectedErr := url.Parse(endpoint)
	return !(returnedErr != nil || expectedErr != nil || returnedURL.Scheme != "https" ||
		returnedURL.User != nil || returnedURL.RawQuery != "" || returnedURL.Fragment != "" ||
		normalizeReconciliationHost(returnedURL) != normalizeReconciliationHost(expectedURL) ||
		!strings.EqualFold(returnedURL.EscapedPath(), expectedURL.EscapedPath()))
}

func checkResponseMatches(response externalCheckResponse, observed models.CheckRun, endpoint string) error {
	check := response.CheckRun
	if !externalCheckResponseURLMatches(response.URL, endpoint) {
		return &externalCheckFailure{kind: "check_repository_link_mismatch", stage: "check"}
	}
	if check.ID != observed.ID || check.App == nil || check.App.ID != observed.App.ID ||
		!strings.EqualFold(check.HeadSHA, observed.HeadSHA) {
		return &externalCheckFailure{kind: "check_identity_mismatch", stage: "check"}
	}
	if observed.StartedAt != nil &&
		((check.StartedAt != nil && check.StartedAt.Before(*observed.StartedAt)) ||
			(check.CompletedAt != nil && check.CompletedAt.Before(*observed.StartedAt))) {
		return &externalCheckFailure{kind: "check_time_regression", stage: "check"}
	}
	return nil
}
