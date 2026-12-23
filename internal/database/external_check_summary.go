package database

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// ExternalActiveCheck is a bounded preview of a nonterminal observed identity.
// Category is derived by the same query as the counters.
type ExternalActiveCheck struct {
	RepositoryID        int64      `json:"repository_id"`
	CheckRunID          int64      `json:"check_run_id"`
	Repository          string     `json:"repository"`
	Name                string     `json:"name"`
	Provider            string     `json:"provider"`
	NativeStatus        string     `json:"native_status"`
	Category            string     `json:"category"`
	StartedAt           *time.Time `json:"started_at"`
	ObservedAt          time.Time  `json:"observed_at"`
	LastReceivedAt      time.Time  `json:"last_received_at"`
	ObservationID       int64      `json:"observation_id"`
	ObservationRevision int64      `json:"observation_revision"`
}

const externalActivePreviewLimit = 25

// ExternalCheckSummary counts retained check identities, not executions across
// different evidence sources. Completed is a retained-history count.
type ExternalCheckSummary struct {
	Running   int64                 `json:"running"`
	Pending   int64                 `json:"pending"`
	Stale     int64                 `json:"stale"`
	Unknown   int64                 `json:"unknown"`
	Completed int64                 `json:"completed"`
	Active    []ExternalActiveCheck `json:"active"`
}

// SummarizeExternalChecks uses the same representative and uncertainty rules
// as ListCheckRunStates. It does not count only a paginated slice or modify
// stored evidence. cutoff is a caller-supplied freshness policy.
func (db *DBWrapper) SummarizeExternalChecks(ctx context.Context, repositoryID, appID int64, excludeNative bool, cutoff time.Time) (ExternalCheckSummary, error) {
	var summary ExternalCheckSummary
	if repositoryID < 0 || appID < -1 || cutoff.IsZero() {
		return summary, fmt.Errorf("invalid external check summary filters")
	}
	return db.queryExternalCheckSummary(ctx, repositoryID, appID, excludeNative, cutoff)
}

// CachedExternalCheckSummary is the live-dashboard read path. Explicit historical
// cutoff queries retain exact semantics via SummarizeExternalChecks.
func (db *DBWrapper) CachedExternalCheckSummary(ctx context.Context, repositoryID, appID int64, excludeNative bool, maxAge time.Duration) (ExternalCheckSummary, error) {
	if repositoryID < 0 || appID < -1 || maxAge <= 0 {
		return ExternalCheckSummary{}, fmt.Errorf("invalid external check summary filters")
	}
	key := externalSummaryKey{repositoryID: repositoryID, appID: appID, excludeNative: excludeNative, maxAge: maxAge}
	return db.checkSummary.get(ctx, key, func(ctx context.Context) (ExternalCheckSummary, error) {
		return db.queryExternalCheckSummary(ctx, repositoryID, appID, excludeNative, time.Now().Add(-maxAge))
	})
}

func (db *DBWrapper) queryExternalCheckSummary(ctx context.Context, repositoryID, appID int64, excludeNative bool, cutoff time.Time) (ExternalCheckSummary, error) {
	var summary ExternalCheckSummary
	var activeJSON string
	err := db.readDB.QueryRowContext(ctx, `
		WITH evidence AS NOT MATERIALIZED (
			SELECT `+checkEvidenceColumns+` FROM check_run_observations
		), representatives AS MATERIALIZED (
			SELECT chosen.*
			FROM check_run_observations first
			JOIN evidence chosen ON chosen.id = (
				SELECT candidate.id FROM evidence candidate
				WHERE candidate.repository_id = first.repository_id AND candidate.check_run_id = first.check_run_id
				ORDER BY `+checkEvidenceOrder+` LIMIT 1
			)
			WHERE (? = 0 OR first.repository_id = ?)
				AND NOT EXISTS (
					SELECT 1 FROM check_run_observations earlier
					WHERE earlier.repository_id = first.repository_id AND earlier.check_run_id = first.check_run_id
						AND earlier.id < first.id
				)
				AND (NOT ? OR NOT (
					COALESCE(json_extract(chosen.snapshot, '$.check_run.app.slug'), '') = 'github-actions'
					AND COALESCE(json_extract(chosen.snapshot, '$.check_run.app.owner.login'), '') = 'github'
					AND COALESCE(json_extract(chosen.snapshot, '$.check_run.app.id'), 0) > 0))
				AND (? = 0 OR
					CASE WHEN COALESCE(json_extract(chosen.snapshot, '$.check_run.app.id'), 0) > 0
						THEN json_extract(chosen.snapshot, '$.check_run.app.id') ELSE -1 END = ?)
		), classified AS MATERIALIZED (
			SELECT chosen.*, CASE
				WHEN native_status = 'completed' THEN 'completed'
				WHEN (`+checkUncertaintyQuery+`) THEN 'unknown'
				WHEN native_status NOT IN ('in_progress', 'queued', 'pending', 'requested', 'waiting') THEN 'unknown'
				WHEN received_at_ms < ? OR event_time < ? OR (
					event_time IS NULL AND
					(SELECT MIN(other.received_at_ms) FROM evidence other
					 WHERE other.repository_id = chosen.repository_id AND other.check_run_id = chosen.check_run_id
					   AND other.native_status = chosen.native_status AND other.event_time IS NULL) < ?
				) THEN 'stale'
				WHEN native_status = 'in_progress' AND event_time IS NULL THEN 'unknown'
				WHEN native_status = 'in_progress' THEN 'running'
				ELSE 'pending'
			END AS category
			FROM representatives chosen
		)
		SELECT COALESCE(SUM(category = 'running'), 0),
			COALESCE(SUM(category = 'pending'), 0),
			COALESCE(SUM(category = 'stale'), 0),
			COALESCE(SUM(category = 'unknown'), 0),
			COALESCE(SUM(category = 'completed'), 0),
			(SELECT json_group_array(json_object(
				'repository_id', repository_id, 'check_run_id', check_run_id,
				'repository', json_extract(snapshot, '$.repository.full_name'),
				'name', json_extract(snapshot, '$.check_run.name'),
				'provider', COALESCE(NULLIF(json_extract(snapshot, '$.check_run.app.name'), ''),
					NULLIF(json_extract(snapshot, '$.check_run.app.slug'), ''),
					CASE WHEN json_extract(snapshot, '$.check_run.app.id') > 0
						THEN 'App #' || json_extract(snapshot, '$.check_run.app.id') END, 'Unidentified provider'),
				'native_status', native_status, 'category', category,
				'started_at', json_extract(snapshot, '$.check_run.started_at'),
				'observed_at', strftime('%Y-%m-%dT%H:%M:%fZ', received_at_ms / 1000.0, 'unixepoch'),
				'observation_id', id,
				'observation_revision', (SELECT MAX(other.id) FROM check_run_observations other
					WHERE other.repository_id = active.repository_id AND other.check_run_id = active.check_run_id),
				'last_received_at', strftime('%Y-%m-%dT%H:%M:%fZ',
					(SELECT MAX(other.received_at_ms) FROM check_run_observations other
						WHERE other.repository_id = active.repository_id AND other.check_run_id = active.check_run_id) / 1000.0, 'unixepoch')
			)) FROM (SELECT * FROM classified WHERE category <> 'completed'
				ORDER BY CASE category WHEN 'running' THEN 0 WHEN 'pending' THEN 1 ELSE 2 END,
					received_at_ms DESC, repository_id, check_run_id LIMIT ?) active)
		FROM classified`, repositoryID, repositoryID, excludeNative, appID, appID,
		cutoff.UnixMilli(), cutoff.UTC().Format(nativeTimeLayout), cutoff.UnixMilli(), externalActivePreviewLimit).Scan(
		&summary.Running, &summary.Pending, &summary.Stale, &summary.Unknown, &summary.Completed, &activeJSON)
	if err != nil {
		return ExternalCheckSummary{}, fmt.Errorf("summarize external checks: %w", err)
	}
	if err := json.Unmarshal([]byte(activeJSON), &summary.Active); err != nil {
		return ExternalCheckSummary{}, fmt.Errorf("decode external active preview: %w", err)
	}
	return summary, nil
}
