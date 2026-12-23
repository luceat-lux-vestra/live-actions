package services

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
)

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
		return "", fmt.Errorf("external check observation is not verifiable")
	}
	if _, err := hex.DecodeString(check.HeadSHA); err != nil {
		return "", fmt.Errorf("invalid external check head SHA")
	}
	if r.host == "github.com" && check.App.Slug == "github-actions" && check.App.Owner != nil && check.App.Owner.Login == "github" {
		return "", fmt.Errorf("recognized native Actions check is not external")
	}
	parts := strings.Split(event.Repository.FullName, "/")
	if len(parts) != 2 || !repositorySegment.MatchString(parts[0]) || !repositorySegment.MatchString(parts[1]) ||
		parts[0] == "." || parts[0] == ".." || parts[1] == "." || parts[1] == ".." {
		return "", fmt.Errorf("invalid external check repository identity")
	}
	return "/repos/" + parts[0] + "/" + parts[1], nil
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
	if candidate.Revision < state.Observation.ID || candidate.Revision <= 0 {
		return result, fmt.Errorf("external verification requires a monotonic observation revision")
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if time.Now().Before(r.retryAt) {
		return result, fmt.Errorf("GitHub reconciliation backoff active")
	}
	repoPath, err := r.externalCheckRepositoryPath(state)
	if err != nil {
		return result, err
	}
	event := state.Observation.Event
	body, err := r.fetchReconciliationWithClient(ctx, client, r.apiBase+repoPath)
	if err != nil {
		return result, err
	}
	var repository models.CheckRepository
	if err := json.Unmarshal(body, &repository); err != nil || repository.ID != event.Repository.ID ||
		!strings.EqualFold(repository.FullName, event.Repository.FullName) {
		return result, fmt.Errorf("GitHub response repository identity mismatch or invalid response")
	}
	endpoint := r.apiBase + repoPath + "/check-runs/" + strconv.FormatInt(event.CheckRun.ID, 10)
	body, err = r.fetchReconciliationWithClient(ctx, client, endpoint)
	if err != nil {
		return result, err
	}
	var response struct {
		models.CheckRun
		URL string `json:"url"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return result, fmt.Errorf("invalid GitHub check response")
	}
	check := response.CheckRun
	returnedURL, returnedErr := url.Parse(response.URL)
	expectedURL, expectedErr := url.Parse(endpoint)
	if returnedErr != nil || expectedErr != nil || returnedURL.Scheme != "https" ||
		returnedURL.User != nil || returnedURL.RawQuery != "" || returnedURL.Fragment != "" ||
		normalizeReconciliationHost(returnedURL) != normalizeReconciliationHost(expectedURL) ||
		!strings.EqualFold(returnedURL.EscapedPath(), expectedURL.EscapedPath()) {
		return result, fmt.Errorf("GitHub response check repository link mismatch")
	}
	if check.ID != event.CheckRun.ID || check.App == nil || check.App.ID != event.CheckRun.App.ID ||
		!strings.EqualFold(check.HeadSHA, event.CheckRun.HeadSHA) {
		return result, fmt.Errorf("GitHub response check identity mismatch")
	}
	if event.CheckRun.StartedAt != nil &&
		((check.StartedAt != nil && check.StartedAt.Before(*event.CheckRun.StartedAt)) ||
			(check.CompletedAt != nil && check.CompletedAt.Before(*event.CheckRun.StartedAt))) {
		return result, fmt.Errorf("GitHub response check timing regressed from the observed identity")
	}
	verification := models.ExternalCheckVerification{
		RepositoryID: repository.ID, CheckRunID: check.ID, AppID: check.App.ID, HeadSHA: check.HeadSHA,
		FirstObservation: state.FirstObservationID, ObservationID: state.Observation.ID, ObservationRevision: candidate.Revision,
		LastReceivedAt: state.LastReceivedAt, VerifiedAt: time.Now().UTC(),
		Status: check.Status, Conclusion: check.Conclusion, StartedAt: check.StartedAt, CompletedAt: check.CompletedAt,
	}
	if err := verification.Validate(); err != nil {
		return result, err
	}
	return verification, nil
}
