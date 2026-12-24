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
	if afterID < 0 || throughID < afterID || limit < 1 || limit > 100 {
		return nil, fmt.Errorf("invalid verification candidate bounds")
	}
	rows, err := db.readDB.QueryContext(ctx, `
		WITH evidence AS NOT MATERIALIZED (
			SELECT `+checkEvidenceColumns+` FROM check_run_observations
		), page AS MATERIALIZED (
			SELECT chosen.*, first.id AS first_id,
				(SELECT MAX(id) FROM check_run_observations other
				 WHERE other.repository_id = first.repository_id AND other.check_run_id = first.check_run_id) AS revision
			FROM check_run_observations first
			JOIN evidence chosen ON chosen.id = (
				SELECT candidate.id FROM evidence candidate
				WHERE candidate.repository_id = first.repository_id AND candidate.check_run_id = first.check_run_id
				ORDER BY `+checkEvidenceOrder+` LIMIT 1
			)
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
				AND NOT EXISTS (
					SELECT 1 FROM external_check_verifications verified
					WHERE verified.repository_id = first.repository_id AND verified.check_run_id = first.check_run_id
						AND verified.observation_revision = (SELECT MAX(id) FROM check_run_observations other
							WHERE other.repository_id = first.repository_id AND other.check_run_id = first.check_run_id)
						AND verified.verified_at_ms >= ?
				)
				AND (`+checkUncertaintyQuery+`) = 0
			ORDER BY first.id LIMIT ?
		)
		SELECT chosen.id, chosen.delivery_id, chosen.received_at_ms, chosen.snapshot,
			(SELECT MAX(received_at_ms) FROM evidence other
				WHERE other.repository_id = chosen.repository_id AND other.check_run_id = chosen.check_run_id),
			0, chosen.first_id, chosen.revision
		FROM page chosen ORDER BY chosen.first_id`, afterID, throughID, excludeNative, cutoff.UnixMilli(), reverifyBefore.UnixMilli(), limit)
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

// StoreExternalCheckVerification persists only positive, typed API evidence.
// The INSERT ... SELECT and monotonic conflict update run atomically on the
// writer. Equal receipt timestamps cannot hide intervening new deliveries.
func (db *DBWrapper) StoreExternalCheckVerification(ctx context.Context, candidate ExternalCheckVerificationCandidate, verification models.ExternalCheckVerification) (bool, error) {
	if err := verification.Validate(); err != nil {
		return false, err
	}
	state := candidate.State
	event := state.Observation.Event
	if candidate.Revision != state.ObservationRevision || candidate.Revision < state.Observation.ID || state.FirstObservationID <= 0 || state.Observation.ID <= 0 ||
		state.OrderingUncertain || event.CheckRun.Status == "completed" ||
		!models.ValidExternalCheckVerificationStatus(event.CheckRun.Status) || event.Repository.ID <= 0 || event.CheckRun.ID <= 0 || event.CheckRun.App == nil || event.CheckRun.App.ID <= 0 ||
		verification.RepositoryID != event.Repository.ID || verification.CheckRunID != event.CheckRun.ID ||
		verification.AppID != event.CheckRun.App.ID || !strings.EqualFold(verification.HeadSHA, event.CheckRun.HeadSHA) ||
		verification.FirstObservation != state.FirstObservationID || verification.ObservationID != state.Observation.ID ||
		verification.ObservationRevision != candidate.Revision || !verification.LastReceivedAt.Equal(state.LastReceivedAt) ||
		verification.VerifiedAt.IsZero() || verification.VerifiedAt.Before(state.LastReceivedAt) {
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
	if err := verification.Validate(); err != nil {
		return models.ExternalCheckVerification{}, err
	}
	return verification, nil
}
