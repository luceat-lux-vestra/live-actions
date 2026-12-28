package services

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
)

// externalSweepCache never persists between sweeps. Keys bind stable repository ID and validated
// canonical/observed path; a batch can only provide positive exact matches.
// Missing, duplicate, paginated and malformed batch evidence cannot establish
// absence or terminal status and falls back to the established individual GET.
type externalSweepCache struct {
	attempts, stored, repoHits, batchHits, prHits int
	batchFallbackErrors                           int
	repos                                         map[externalRepoKey]models.CheckRepository
	groupMembers                                  map[externalHeadKey]map[int64]struct{}
	batches                                       map[externalHeadKey]externalCheckBatch
	knownRevisions                                map[externalRevisionKey]uint64
	knownThrough                                  uint64
	batchTried                                    map[externalHeadKey]bool
	prPages                                       map[externalPRKey]externalPRPage
}
type externalRepoKey struct {
	id   int64
	path string
}
type externalHeadKey struct {
	repo externalRepoKey
	sha  string
}
type externalPRKey struct {
	repoID   int64
	endpoint string
}

// A receipt timestamp is stored at millisecond precision. Timestamp equality
// cannot establish that a cached API page was fetched after this exact revision.
// A bounded, in-memory ordinal records which candidates were visible before each
// request; the existing persistence CAS still protects later revisions.
type externalRevisionKey struct {
	repoID, checkID, revision int64
}
type externalCheckBatch struct {
	entries      map[int64]externalCheckResponse
	knownThrough uint64
}
type externalPRPage struct {
	prs          []models.ExternalCheckPullRequest
	complete     bool
	at           time.Time
	err          error
	knownThrough uint64
}
type externalCheckResponse struct {
	models.CheckRun
	URL        string `json:"url"`
	verifiedAt time.Time
}

func newExternalSweepCache() *externalSweepCache {
	return &externalSweepCache{
		repos:          make(map[externalRepoKey]models.CheckRepository),
		groupMembers:   make(map[externalHeadKey]map[int64]struct{}),
		batches:        make(map[externalHeadKey]externalCheckBatch),
		knownRevisions: make(map[externalRevisionKey]uint64),
		batchTried:     make(map[externalHeadKey]bool),
		prPages:        make(map[externalPRKey]externalPRPage),
	}
}
func (c *externalSweepCache) noteRevision(key externalRevisionKey) {
	if _, ok := c.knownRevisions[key]; !ok {
		c.knownThrough++
		c.knownRevisions[key] = c.knownThrough
	}
}
func (c *externalSweepCache) knownBefore(key externalRevisionKey, through uint64) bool {
	ordinal, ok := c.knownRevisions[key]
	return ok && ordinal <= through
}
func (c *externalSweepCache) register(r *RunReconciler, candidates []database.ExternalCheckVerificationCandidate) {
	c.groupMembers = make(map[externalHeadKey]map[int64]struct{})
	for _, candidate := range candidates {
		if r.external.isDeferred(candidate.Revision) {
			continue
		}
		if until, ok := r.external.failedUntil[candidate.Revision]; ok && r.externalTime().Before(until) {
			continue
		}
		path, err := r.externalCheckRepositoryPath(candidate.State)
		if err != nil {
			continue
		}
		event := candidate.State.Observation.Event
		c.noteRevision(externalRevisionKey{event.Repository.ID, event.CheckRun.ID, candidate.Revision})
		key := externalHeadKey{externalRepoKey{event.Repository.ID, strings.ToLower(path)}, strings.ToLower(event.CheckRun.HeadSHA)}
		if c.groupMembers[key] == nil {
			c.groupMembers[key] = make(map[int64]struct{})
		}
		c.groupMembers[key][event.CheckRun.ID] = struct{}{}
	}
}
func (c *externalSweepCache) repository(ctx context.Context, r *RunReconciler, client *http.Client, path string, id int64) (models.CheckRepository, error) {
	key := externalRepoKey{id, strings.ToLower(path)}
	if repo, ok := c.repos[key]; ok {
		c.repoHits++
		return repo, nil
	}
	body, err := r.fetchReconciliationWithClient(ctx, client, r.apiBase+path)
	if err != nil {
		return models.CheckRepository{}, &externalCheckFailure{kind: "lookup_failed", stage: "repository", cause: err}
	}
	var repository models.CheckRepository
	if err := json.Unmarshal(body, &repository); err != nil {
		return repository, &externalCheckFailure{kind: "invalid_repository_response", stage: "repository"}
	}
	if repository.ID != id {
		return repository, &externalCheckFailure{kind: "repository_identity_mismatch", stage: "repository"}
	}
	if _, ok := externalCheckRepositoryNamePath(repository.FullName); !ok {
		return repository, &externalCheckFailure{kind: "invalid_canonical_repository", stage: "repository"}
	}
	c.repos[key] = repository
	return repository, nil
}

func (c *externalSweepCache) check(ctx context.Context, r *RunReconciler, client *http.Client, observedPath, canonicalPath string, repoID int64, observed models.CheckRun, revision externalRevisionKey) (externalCheckResponse, error) {
	observedKey := externalHeadKey{externalRepoKey{repoID, strings.ToLower(observedPath)}, strings.ToLower(observed.HeadSHA)}
	key := externalHeadKey{externalRepoKey{repoID, strings.ToLower(canonicalPath)}, strings.ToLower(observed.HeadSHA)}
	if len(c.groupMembers[observedKey]) >= 2 && !c.batchTried[key] {
		if err := c.loadBatch(ctx, r, client, canonicalPath, key, observed.HeadSHA); err != nil {
			return externalCheckResponse{}, err
		}
	}
	batch := c.batches[key]
	if response, ok := batch.entries[observed.ID]; ok && c.knownBefore(revision, batch.knownThrough) {
		endpoint := r.apiBase + canonicalPath + "/check-runs/" + strconv.FormatInt(observed.ID, 10)
		if checkResponseMatches(response, observed, endpoint) == nil && validBatchCheck(response, repoID) {
			c.batchHits++
			return response, nil
		}
	}
	endpoint := r.apiBase + canonicalPath + "/check-runs/" + strconv.FormatInt(observed.ID, 10)
	body, err := r.fetchReconciliationWithClient(ctx, client, endpoint)
	if err != nil {
		return externalCheckResponse{}, &externalCheckFailure{kind: "lookup_failed", stage: "check", cause: err}
	}
	var response externalCheckResponse
	if json.Unmarshal(body, &response) != nil {
		return response, &externalCheckFailure{kind: "invalid_check_response", stage: "check"}
	}
	response.verifiedAt = r.externalTime().UTC()
	return response, nil
}

// loadBatch attempts one bounded list read for a same-head group; only
// transport-budget/backoff errors stop the caller, while invalid or unavailable
// entries preserve the individual exact-check fallback.
func (c *externalSweepCache) loadBatch(ctx context.Context, r *RunReconciler, client *http.Client, canonicalPath string, key externalHeadKey, headSHA string) error {
	c.batchTried[key] = true
	knownThrough := c.knownThrough
	// One bounded page only. filter=all avoids latest-app/name selection.
	body, err := r.fetchReconciliationWithClient(ctx, client, r.apiBase+canonicalPath+"/commits/"+headSHA+"/check-runs?filter=all&per_page=100")
	if err != nil {
		if ctx.Err() != nil || r.externalTime().Before(r.retryAt) || isExternalSweepBudgetError(err) {
			return err
		}
		c.batchFallbackErrors++
	} else {
		var page struct {
			CheckRuns []externalCheckResponse `json:"check_runs"`
		}
		if json.Unmarshal(body, &page) == nil && len(page.CheckRuns) <= 100 && page.CheckRuns != nil {
			found := make(map[int64]externalCheckResponse)
			duplicate := make(map[int64]bool)
			for _, entry := range page.CheckRuns {
				if _, ok := found[entry.ID]; ok {
					duplicate[entry.ID] = true
				}
				entry.verifiedAt = r.externalTime().UTC()
				found[entry.ID] = entry
			}
			for id := range duplicate {
				delete(found, id)
			}
			c.batches[key] = externalCheckBatch{entries: found, knownThrough: knownThrough}
		}
	}

	return nil
}

func (c *externalSweepCache) pullRequests(ctx context.Context, r *RunReconciler, client *http.Client, revision externalRevisionKey, endpoint string) ([]models.ExternalCheckPullRequest, bool, time.Time, error) {
	key := externalPRKey{revision.repoID, endpoint}
	if page, ok := c.prPages[key]; ok && c.knownBefore(revision, page.knownThrough) {
		c.prHits++
		return page.prs, page.complete, page.at, page.err
	}
	knownThrough := c.knownThrough
	prs, complete, err := r.fetchCheckPRPage(ctx, client, endpoint)
	at := r.externalTime().UTC()
	if err == nil || (ctx.Err() == nil && !isExternalSweepBudgetError(err) && !r.externalTime().Before(r.retryAt)) {
		// A failed common page is unknown for exact revisions already known
		// before its request. A newly selected revision needs new evidence.
		c.prPages[key] = externalPRPage{prs, complete, at, err, knownThrough}
	}
	return prs, complete, at, err
}

func validBatchCheck(response externalCheckResponse, repoID int64) bool {
	check := response.CheckRun
	if check.App == nil {
		return false
	}
	v := models.ExternalCheckVerification{RepositoryID: repoID, CheckRunID: check.ID, AppID: check.App.ID, HeadSHA: check.HeadSHA,
		FirstObservation: 1, ObservationID: 1, ObservationRevision: 1, LastReceivedAt: response.verifiedAt, VerifiedAt: response.verifiedAt,
		Status: check.Status, Conclusion: check.Conclusion, StartedAt: check.StartedAt, CompletedAt: check.CompletedAt}
	return v.Validate() == nil
}

// preferOpenFirst allows a repository with multiple distinct observed heads to check
// the shared bounded open-PR page first. Its exact positive match is sufficient;
// every negative still follows the conservative associated-PR procedure.
func (c *externalSweepCache) preferOpenFirst(repoID int64, endpoint string) bool {
	if _, ok := c.prPages[externalPRKey{repoID, endpoint}]; ok {
		return true
	}
	heads := 0
	for group := range c.groupMembers {
		if group.repo.id == repoID {
			heads++
			if heads >= 2 {
				return true
			}
		}
	}
	return false
}
