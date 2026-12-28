package database

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/models"
)

// ExternalCheckVerificationCandidate carries a consistent read snapshot and
// its monotonic per-identity revision, independent of native timestamp order.
type ExternalCheckVerificationCandidate struct {
	State    models.CheckRunState
	Revision int64
}

func (db *DBWrapper) ExternalCheckVerificationUpperID(ctx context.Context) (int64, error) {
	var id int64
	err := db.readDB.QueryRowContext(ctx, "SELECT COALESCE(MAX(id), 0) FROM check_run_observations").Scan(&id)
	return id, err
}

// ListExternalCheckVerificationCandidates scans retained check identities in
// ascending first-observation order. Backoff/reverification age are independent
// of receipt time; a new observation revision makes an old verification unusable.
// Exclude intrinsically contradictory nonterminal evidence before the page
// limit, using the same uncertainty expression as the observation read APIs.
// Full snapshot decoding and verifier-side eligibility still guard every lookup.
func (db *DBWrapper) ListExternalCheckVerificationCandidates(ctx context.Context, cutoff, reverifyBefore time.Time, afterID, throughID int64, limit int, excludeNative bool) ([]ExternalCheckVerificationCandidate, error) {
	return db.ListExternalCheckScheduledCandidates(ctx, cutoff, reverifyBefore, afterID, throughID, limit, excludeNative, ExternalCheckVerificationSchedule{TerminalBefore: reverifyBefore, ObsoleteBefore: reverifyBefore})
}

// ExternalCheckVerificationSchedule separates old confirmed terminal/obsolete
// rechecks from live candidates and allows a bounded recent/current priority
// lane without advancing the historical first-observation cursor.
type ExternalCheckVerificationSchedule struct {
	TerminalBefore, ObsoleteBefore           time.Time
	PrioritySince                            time.Time
	PreferActive                             bool
	SkipTerminalRefresh, OnlyTerminalRefresh bool
}

// externalCandidateQueryPlan keeps the historical and priority lane's SQL
// shape separate from parameter binding and result decoding.
type externalCandidateQueryPlan struct {
	priority                                                                       bool
	order, innerOrder, innerLimit, outerLimit, rankCTE, finalSource, prioritySeeds string
}

func planExternalCandidates(policy ExternalCheckVerificationSchedule) externalCandidateQueryPlan {
	priority := !policy.PrioritySince.IsZero()
	order := "first_id ASC"
	if priority {
		if policy.PreferActive {
			order = "prior_active DESC, CASE WHEN prior_active THEN priority_time ELSE -priority_time END ASC, CASE WHEN prior_active THEN first_id ELSE -first_id END ASC"
		} else {
			order = "prior_active ASC, CASE WHEN prior_active THEN priority_time ELSE -priority_time END ASC, CASE WHEN prior_active THEN first_id ELSE -first_id END ASC"
		}
	}
	// Historical pages use the first-observation ID index and stop at the
	// requested eligible page. Priority scans start only from identities
	// having a recent receipt (received-at index) or a prior active snapshot
	// (verification table), not from the entire retained observation history.
	// The existing exact-revision join below still validates active evidence.
	innerOrder := "first.id ASC"
	innerLimit, outerLimit := "LIMIT ?", ""
	finalSource := "eligible"
	rankCTE := ""
	if priority {
		innerOrder = order
		innerLimit, outerLimit = "LIMIT ?", "LIMIT ?"
		// Order and materialize only a bounded 4x priority shortlist before
		// repository ranking; never window-rank the whole eligible set.
		// Recent arrivals and due active candidates retain their priority
		// order within the shortlist. The independent historical cursor
		// covers identities outside it without advancing priority state.
		rankCTE = ", ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY repository_id ORDER BY " + order + ") AS repo_rank FROM eligible)"
		finalSource = "ranked"
		order = "repo_rank ASC, " + order
	}
	var prioritySeeds string
	if priority {
		prioritySeeds = `JOIN (
			SELECT (SELECT MIN(first_ob.id) FROM check_run_observations first_ob
				WHERE first_ob.repository_id=recent.repository_id AND first_ob.check_run_id=recent.check_run_id) AS first_id
			FROM check_run_observations recent
			WHERE recent.received_at_ms >= ?
			UNION
			SELECT (SELECT MIN(first_ob.id) FROM check_run_observations first_ob
				WHERE first_ob.repository_id=prior.repository_id AND first_ob.check_run_id=prior.check_run_id)
			FROM external_check_verifications prior
			WHERE json_extract(prior.snapshot,'$.pr_scope')='current_open_head'
				AND json_extract(prior.snapshot,'$.status') IN ('queued','waiting','requested','pending','in_progress')
				AND prior.observation_revision=(SELECT MAX(other.id) FROM check_run_observations other
					WHERE other.repository_id=prior.repository_id AND other.check_run_id=prior.check_run_id)
		) seeds ON seeds.first_id=first.id`
	}
	return externalCandidateQueryPlan{priority: priority, order: order, innerOrder: innerOrder,
		innerLimit: innerLimit, outerLimit: outerLimit, rankCTE: rankCTE, finalSource: finalSource, prioritySeeds: prioritySeeds}
}

func (p externalCandidateQueryPlan) args(policy ExternalCheckVerificationSchedule, cutoff, reverifyBefore time.Time, afterID, throughID int64, limit int, excludeNative bool) []any {
	var args []any
	if p.priority {
		args = append(args, policy.PrioritySince.UnixMilli())
	}
	args = append(args, afterID, throughID, excludeNative, cutoff.UnixMilli(), policy.SkipTerminalRefresh, policy.OnlyTerminalRefresh, policy.TerminalBefore.UnixMilli(), policy.ObsoleteBefore.UnixMilli(), reverifyBefore.UnixMilli())
	if p.priority {
		args = append(args, 4*limit, limit)
	} else {
		args = append(args, limit)
	}
	return args
}

func (db *DBWrapper) ListExternalCheckScheduledCandidates(ctx context.Context, cutoff, reverifyBefore time.Time, afterID, throughID int64, limit int, excludeNative bool, policy ExternalCheckVerificationSchedule) ([]ExternalCheckVerificationCandidate, error) {

	if (policy.SkipTerminalRefresh && policy.OnlyTerminalRefresh) || afterID < 0 || throughID < afterID || limit < 1 || limit > 100 || policy.TerminalBefore.IsZero() || policy.ObsoleteBefore.IsZero() {
		return nil, fmt.Errorf("invalid verification candidate bounds")
	}
	plan := planExternalCandidates(policy)
	args := plan.args(policy, cutoff, reverifyBefore, afterID, throughID, limit, excludeNative)
	rows, err := db.readDB.QueryContext(ctx, `
		WITH evidence AS NOT MATERIALIZED (
			SELECT `+checkEvidenceColumns+` FROM check_run_observations
		), eligible AS MATERIALIZED (
			SELECT chosen.*, first.id AS first_id,
				(SELECT MAX(id) FROM check_run_observations other
				 WHERE other.repository_id = first.repository_id AND other.check_run_id = first.check_run_id) AS revision,
                (SELECT MAX(received_at_ms) FROM evidence other
                 WHERE other.repository_id=first.repository_id AND other.check_run_id=first.check_run_id) AS last_received,
                COALESCE(json_extract(verified.snapshot,'$.pr_scope')='current_open_head'
                    AND json_extract(verified.snapshot,'$.status') IN ('queued','waiting','requested','pending','in_progress'),0) AS prior_active,
                COALESCE(verified.verified_at_ms, chosen.received_at_ms) AS priority_time
			FROM check_run_observations first
            `+plan.prioritySeeds+`
			JOIN evidence chosen ON chosen.id = (
				SELECT candidate.id FROM evidence candidate
				WHERE candidate.repository_id = first.repository_id AND candidate.check_run_id = first.check_run_id
				ORDER BY `+checkEvidenceOrder+` LIMIT 1
			)
			LEFT JOIN external_check_verifications verified ON verified.repository_id=first.repository_id
                AND verified.check_run_id=first.check_run_id
                AND verified.observation_revision=(SELECT MAX(id) FROM check_run_observations other
                    WHERE other.repository_id=first.repository_id AND other.check_run_id=first.check_run_id)
            WHERE first.id > ? AND first.id <= ?
				AND NOT EXISTS (
					SELECT 1 FROM check_run_observations earlier
					WHERE earlier.repository_id = first.repository_id AND earlier.check_run_id = first.check_run_id AND earlier.id < first.id
				)
				AND chosen.native_status IN ('queued', 'waiting', 'requested', 'pending', 'in_progress')
				AND chosen.conclusion = ''
				AND json_extract(chosen.snapshot, '$.check_run.completed_at') IS NULL
				AND COALESCE(json_extract(chosen.snapshot, '$.check_run.app.id'), 0) > 0
				AND (NOT ? OR NOT (
					COALESCE(json_extract(chosen.snapshot, '$.check_run.app.slug'), '') = 'github-actions'
					AND COALESCE(json_extract(chosen.snapshot, '$.check_run.app.owner.login'), '') = 'github'))
				AND (SELECT MAX(received_at_ms) FROM evidence other
					WHERE other.repository_id = first.repository_id AND other.check_run_id = first.check_run_id) <= ?
                AND (NOT ? OR verified.repository_id IS NULL OR json_extract(verified.snapshot,'$.status')<>'completed')
                AND (NOT ? OR json_extract(verified.snapshot,'$.status')='completed')
                AND (verified.repository_id IS NULL OR verified.verified_at_ms < CASE
                    WHEN json_extract(verified.snapshot,'$.status')='completed' THEN ?
                    WHEN json_extract(verified.snapshot,'$.pr_scope') IN ('obsolete','unknown','unassociated') THEN ?
                    ELSE ? END)
				AND (`+checkUncertaintyQuery+`) = 0
            ORDER BY `+plan.innerOrder+" "+plan.innerLimit+`
        )`+plan.rankCTE+`
        SELECT chosen.id, chosen.delivery_id, chosen.received_at_ms, chosen.snapshot,
			chosen.last_received,
			0, chosen.first_id, chosen.revision
		FROM `+plan.finalSource+` chosen ORDER BY `+plan.order+" "+plan.outerLimit, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []ExternalCheckVerificationCandidate
	for rows.Next() {
		var candidate ExternalCheckVerificationCandidate
		candidate.State, err = scanCheckState(rows)
		candidate.Revision = candidate.State.ObservationRevision
		if err != nil {
			return nil, err
		}
		candidates = append(candidates, candidate)
	}
	return candidates, rows.Err()
}

// Validate the observed candidate before dereferencing any optional identities.
func validExternalVerificationCandidate(candidate ExternalCheckVerificationCandidate) bool {
	state := candidate.State
	event := state.Observation.Event
	return !(candidate.Revision != state.ObservationRevision || candidate.Revision < state.Observation.ID || state.FirstObservationID <= 0 || state.Observation.ID <= 0 ||
		state.OrderingUncertain || event.CheckRun.Status == "completed" ||
		!models.ValidExternalCheckVerificationStatus(event.CheckRun.Status) || event.Repository.ID <= 0 || event.CheckRun.ID <= 0 || event.CheckRun.App == nil || event.CheckRun.App.ID <= 0)
}

// Bind a verification snapshot to the exact selected observation revision.
// Call only after the candidate has passed validExternalVerificationCandidate.
func externalVerificationMatches(candidate ExternalCheckVerificationCandidate, verification models.ExternalCheckVerification) bool {
	state := candidate.State
	event := state.Observation.Event
	return !(verification.RepositoryID != event.Repository.ID || verification.CheckRunID != event.CheckRun.ID ||
		verification.AppID != event.CheckRun.App.ID || !strings.EqualFold(verification.HeadSHA, event.CheckRun.HeadSHA) ||
		verification.FirstObservation != state.FirstObservationID || verification.ObservationID != state.Observation.ID ||
		verification.ObservationRevision != candidate.Revision || !verification.LastReceivedAt.Equal(state.LastReceivedAt) ||
		verification.VerifiedAt.IsZero() || verification.VerifiedAt.Before(state.LastReceivedAt))
}

// StoreExternalCheckVerification persists only positive, typed API evidence.
// The INSERT ... SELECT and monotonic conflict update run atomically on the
// writer. Equal receipt timestamps cannot hide intervening new deliveries.
func (db *DBWrapper) StoreExternalCheckVerification(ctx context.Context, candidate ExternalCheckVerificationCandidate, verification models.ExternalCheckVerification) (bool, error) {
	if err := verification.Validate(); err != nil {
		return false, err
	}
	if !validExternalVerificationCandidate(candidate) || !externalVerificationMatches(candidate, verification) {
		return false, fmt.Errorf("verification does not match the selected observation revision")
	}
	snapshot, err := json.Marshal(verification)
	if err != nil {
		return false, err
	}
	result, err := db.writeDB.ExecContext(ctx, `
		INSERT INTO external_check_verifications (repository_id, check_run_id, observation_revision, verified_at_ms, snapshot)
		SELECT ?, ?, ?, ?, ?
		WHERE ? = (SELECT MAX(id) FROM check_run_observations WHERE repository_id = ? AND check_run_id = ?)
			AND ? = (SELECT MIN(id) FROM check_run_observations WHERE repository_id = ? AND check_run_id = ?)
		ON CONFLICT (repository_id, check_run_id) DO UPDATE SET
			observation_revision = excluded.observation_revision, verified_at_ms = excluded.verified_at_ms, snapshot = excluded.snapshot
		WHERE excluded.observation_revision > external_check_verifications.observation_revision
			OR (excluded.observation_revision = external_check_verifications.observation_revision
				AND excluded.verified_at_ms > external_check_verifications.verified_at_ms)`,
		verification.RepositoryID, verification.CheckRunID, candidate.Revision, verification.VerifiedAt.UnixMilli(), string(snapshot),
		candidate.Revision, verification.RepositoryID, verification.CheckRunID, verification.FirstObservation, verification.RepositoryID, verification.CheckRunID)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	if err == nil && count > 0 {
		db.checkSummary.invalidate()
	}
	return count > 0, err
}

// GetExternalCheckVerification returns only evidence tied to the still-current
// observation revision. It never queries GitHub at request time.
func (db *DBWrapper) GetExternalCheckVerification(ctx context.Context, repositoryID, checkRunID int64) (models.ExternalCheckVerification, error) {
	var verification models.ExternalCheckVerification
	if repositoryID <= 0 || checkRunID <= 0 {
		return verification, fmt.Errorf("invalid check identity")
	}
	var snapshot string
	var revision int64
	err := db.readDB.QueryRowContext(ctx, `
		SELECT snapshot, observation_revision FROM external_check_verifications v
		WHERE repository_id = ? AND check_run_id = ?
			AND observation_revision = (SELECT MAX(id) FROM check_run_observations other
				WHERE other.repository_id = v.repository_id AND other.check_run_id = v.check_run_id)`, repositoryID, checkRunID).Scan(&snapshot, &revision)
	if err != nil {
		return verification, err
	}
	if err := json.Unmarshal([]byte(snapshot), &verification); err != nil {
		return models.ExternalCheckVerification{}, fmt.Errorf("decode external check verification: %w", err)
	}
	if verification.RepositoryID != repositoryID || verification.CheckRunID != checkRunID || verification.ObservationRevision != revision {
		return models.ExternalCheckVerification{}, fmt.Errorf("external verification storage identity mismatch")
	}
	// A pre-presence snapshot may claim obsolete for a closed PR without
	// merge-state evidence. Derive unknown for that legacy read only;
	// the stored evidence remains immutable and current summary agrees.
	if verification.PRScope == "obsolete" {
		for _, pr := range verification.PullRequests {
			if pr.State == "closed" && !pr.MergeStateKnown {
				verification.PRScope = "unknown"
				break
			}
		}
	}
	if err := verification.Validate(); err != nil {
		return models.ExternalCheckVerification{}, err
	}
	return verification, nil
}
