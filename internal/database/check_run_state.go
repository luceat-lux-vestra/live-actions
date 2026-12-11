package database

import (
	"context"
	"fmt"
	"time"

	"github.com/gateixeira/live-actions/models"
)

// GetCheckRunState selects one representative observation using native event
// timestamps, never receipt order. Completed observations use completed_at;
// other observations use started_at. With equal or absent timestamps,
// completion wins over nonterminal states and delivery ID breaks ties.
// Missing or conflicting evidence is surfaced via OrderingUncertain.
// An absent identity returns sql.ErrNoRows.
func (db *DBWrapper) GetCheckRunState(ctx context.Context, repositoryID, checkRunID int64) (models.CheckRunState, error) {
	if repositoryID <= 0 || checkRunID <= 0 {
		return models.CheckRunState{}, fmt.Errorf("invalid check identity")
	}

	var state models.CheckRunState
	var receivedAt, lastReceivedAt int64
	var snapshot string
	err := db.readDB.QueryRowContext(ctx, `
		WITH evidence AS (
			SELECT id, delivery_id, received_at_ms, snapshot,
				json_extract(snapshot, '$.check_run.status') AS native_status,
				COALESCE(json_extract(snapshot, '$.check_run.conclusion'), '') AS conclusion,
				CASE WHEN json_extract(snapshot, '$.check_run.status') = 'completed'
					THEN julianday(json_extract(snapshot, '$.check_run.completed_at'))
					ELSE julianday(json_extract(snapshot, '$.check_run.started_at'))
				END AS event_time
			FROM check_run_observations
			WHERE repository_id = ? AND check_run_id = ?
		), chosen AS (
			SELECT * FROM evidence
			ORDER BY event_time DESC, (native_status = 'completed') DESC, delivery_id DESC
			LIMIT 1
		)
		SELECT chosen.id, chosen.delivery_id, chosen.received_at_ms, chosen.snapshot,
			(SELECT MAX(received_at_ms) FROM evidence),
			EXISTS (
				SELECT 1 FROM evidence other
				WHERE (other.native_status <> chosen.native_status OR other.conclusion <> chosen.conclusion)
					AND (other.event_time IS NULL OR chosen.event_time IS NULL OR other.event_time = chosen.event_time)
			)
		FROM chosen`, repositoryID, checkRunID).Scan(
		&state.Observation.ID, &state.Observation.DeliveryID, &receivedAt, &snapshot,
		&lastReceivedAt, &state.OrderingUncertain)
	if err != nil {
		return models.CheckRunState{}, err
	}
	state.Observation.ReceivedAt = time.UnixMilli(receivedAt).UTC()
	state.LastReceivedAt = time.UnixMilli(lastReceivedAt).UTC()
	state.Observation.Event, err = models.DecodeCheckRunEvent([]byte(snapshot))
	if err != nil {
		return models.CheckRunState{}, fmt.Errorf("decode check state: %w", err)
	}
	return state, nil
}
