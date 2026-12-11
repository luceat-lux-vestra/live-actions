package database

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/models"
)

// StoreCommitStatusObservation retains each distinct publication once.
// Status IDs identify immutable publications, even across redeliveries
// with different delivery IDs. Receipt time never determines publication order.
func (db *DBWrapper) StoreCommitStatusObservation(ctx context.Context, event models.CommitStatusEvent, deliveryID string, receivedAt time.Time) (bool, error) {
	if strings.TrimSpace(deliveryID) == "" || receivedAt.IsZero() {
		return false, fmt.Errorf("status observation requires delivery ID and receipt time")
	}
	snapshot, err := json.Marshal(event)
	if err != nil {
		return false, err
	}
	event, err = models.DecodeCommitStatusEvent(snapshot)
	if err != nil {
		return false, err
	}
	snapshot, err = json.Marshal(event)
	if err != nil {
		return false, err
	}
	// Fixed-width UTC timestamps retain fractional precision and sort
	// chronologically without relying on local time zones or SQLite floats.
	createdAt := event.CreatedAt.UTC().Format("2006-01-02T15:04:05.000000000Z")
	result, err := db.writeDB.ExecContext(ctx, `
		INSERT INTO commit_status_observations
			(repository_id, status_id, commit_sha, context_key, delivery_id, created_at, received_at_ms, snapshot)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (repository_id, status_id) DO NOTHING`,
		event.Repository.ID, event.ID, event.SHA, strings.ToLower(event.Context), deliveryID,
		createdAt, receivedAt.UnixMilli(), string(snapshot))
	if err != nil {
		return false, fmt.Errorf("store status observation: %w", err)
	}
	count, err := result.RowsAffected()
	return count > 0, err
}

// ListCommitStatusStates returns the latest publication per repository,
// commit and case-insensitive context, using creation time and status ID.
// The stable first-observation cursor is independent of publication time.
func (db *DBWrapper) ListCommitStatusStates(ctx context.Context, filter models.CommitStatusFilter) ([]models.CommitStatusState, error) {
	if filter.RepositoryID < 0 || filter.BeforeID < 0 || filter.Limit < 1 || filter.Limit > 101 ||
		len(filter.Context) > 512 || len(filter.State) > 128 {
		return nil, fmt.Errorf("invalid status filters or pagination")
	}
	rows, err := db.readDB.QueryContext(ctx, `
		WITH ranked AS (
			SELECT snapshot,
				ROW_NUMBER() OVER (PARTITION BY repository_id, commit_sha, context_key ORDER BY created_at DESC, status_id DESC) AS rank,
				MIN(id) OVER (PARTITION BY repository_id, commit_sha, context_key) AS first_id,
				MAX(received_at_ms) OVER (PARTITION BY repository_id, commit_sha, context_key) AS last_received,
				context_key
			FROM commit_status_observations
			WHERE (? = 0 OR repository_id = ?)
		)
		SELECT first_id, last_received, snapshot FROM ranked
		WHERE rank = 1
			AND (? = 0 OR first_id < ?)
			AND (? = '' OR context_key = ?)
			AND (? = '' OR json_extract(snapshot, '$.state') = ?)
		ORDER BY first_id DESC LIMIT ?`, filter.RepositoryID, filter.RepositoryID,
		filter.BeforeID, filter.BeforeID, filter.Context, strings.ToLower(filter.Context),
		filter.State, filter.State, filter.Limit)
	if err != nil {
		return nil, fmt.Errorf("list commit statuses: %w", err)
	}
	defer rows.Close()
	states := make([]models.CommitStatusState, 0)
	for rows.Next() {
		var state models.CommitStatusState
		var receivedAt int64
		var snapshot string
		if err := rows.Scan(&state.FirstObservationID, &receivedAt, &snapshot); err != nil {
			return nil, err
		}
		state.LastReceivedAt = time.UnixMilli(receivedAt).UTC()
		state.Event, err = models.DecodeCommitStatusEvent([]byte(snapshot))
		if err != nil {
			return nil, fmt.Errorf("decode stored commit status: %w", err)
		}
		states = append(states, state)
	}
	return states, rows.Err()
}
