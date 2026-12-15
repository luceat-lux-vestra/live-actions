package database

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

const maxExternalHistoryBuckets = 120

// ExternalCheckHistoryPoint counts representative completion evidence, not
// every attempt or an inferred concurrency sample.
type ExternalCheckHistoryPoint struct {
	Timestamp int64 `json:"timestamp"`
	Completed int64 `json:"completed"`
	Failed    int64 `json:"failed"`
}

type ExternalCheckHistory struct {
	From               time.Time                   `json:"from"`
	Until              time.Time                   `json:"until"`
	BucketSeconds      int64                       `json:"bucket_seconds"`
	Completed          int64                       `json:"completed"`
	Failed             int64                       `json:"failed"`
	DurationSamples    int64                       `json:"duration_samples"`
	AvgDurationSeconds *float64                    `json:"avg_duration_seconds"`
	Points             []ExternalCheckHistoryPoint `json:"points"`
}

// GetExternalCheckHistory first selects candidate identities by completion time,
// then resolves their representative from all retained observations. This
// prevents an older completion from counting after a later observed reopen.
func (db *DBWrapper) GetExternalCheckHistory(ctx context.Context, repositoryID, appID int64, excludeNative bool, from, until time.Time, bucket time.Duration) (ExternalCheckHistory, error) {
	span := until.Sub(from)
	if repositoryID < 0 || appID < -1 || from.IsZero() || !until.After(from) ||
		bucket < time.Second || bucket%time.Second != 0 || span%bucket != 0 ||
		span/bucket > maxExternalHistoryBuckets {
		return ExternalCheckHistory{}, fmt.Errorf("invalid external history scope or window")
	}
	from, until = from.UTC(), until.UTC()
	history := ExternalCheckHistory{
		From: from, Until: until, BucketSeconds: int64(bucket / time.Second),
		Points: make([]ExternalCheckHistoryPoint, int(span/bucket)),
	}
	for i := range history.Points {
		history.Points[i].Timestamp = from.Add(time.Duration(i) * bucket).Unix()
	}

	rows, err := db.readDB.QueryContext(ctx, `
		WITH evidence AS NOT MATERIALIZED (
			SELECT `+checkEvidenceColumns+` FROM check_run_observations
		), candidates AS MATERIALIZED (
			SELECT DISTINCT repository_id, check_run_id FROM check_run_observations
			WHERE json_extract(snapshot, '$.check_run.status') = 'completed'
				AND event_time >= ? AND event_time < ?
				AND (? = 0 OR repository_id = ?)
				AND (NOT ? OR NOT (
					COALESCE(json_extract(snapshot, '$.check_run.app.slug'), '') = 'github-actions'
					AND COALESCE(json_extract(snapshot, '$.check_run.app.owner.login'), '') = 'github'
					AND COALESCE(json_extract(snapshot, '$.check_run.app.id'), 0) > 0))
				AND (? = 0 OR CASE WHEN COALESCE(json_extract(snapshot, '$.check_run.app.id'), 0) > 0
					THEN json_extract(snapshot, '$.check_run.app.id') ELSE -1 END = ?)
		)
		SELECT chosen.event_time, chosen.conclusion, json_extract(chosen.snapshot, '$.check_run.started_at')
		FROM candidates first
		JOIN evidence chosen ON chosen.id = (
			SELECT candidate.id FROM evidence candidate
			WHERE candidate.repository_id = first.repository_id AND candidate.check_run_id = first.check_run_id
			ORDER BY `+checkEvidenceOrder+` LIMIT 1
		)
		WHERE chosen.native_status = 'completed' AND chosen.event_time >= ? AND chosen.event_time < ?
			AND (NOT ? OR NOT (
				COALESCE(json_extract(chosen.snapshot, '$.check_run.app.slug'), '') = 'github-actions'
				AND COALESCE(json_extract(chosen.snapshot, '$.check_run.app.owner.login'), '') = 'github'
				AND COALESCE(json_extract(chosen.snapshot, '$.check_run.app.id'), 0) > 0))
			AND (? = 0 OR CASE WHEN COALESCE(json_extract(chosen.snapshot, '$.check_run.app.id'), 0) > 0
				THEN json_extract(chosen.snapshot, '$.check_run.app.id') ELSE -1 END = ?)`,
		from.Format(nativeTimeLayout), until.Format(nativeTimeLayout), repositoryID, repositoryID, excludeNative, appID, appID,
		from.Format(nativeTimeLayout), until.Format(nativeTimeLayout), excludeNative, appID, appID)
	if err != nil {
		return ExternalCheckHistory{}, fmt.Errorf("query external check history: %w", err)
	}
	defer rows.Close()

	var durationTotal float64
	for rows.Next() {
		var completionKey, conclusion string
		var startValue sql.NullString
		if err := rows.Scan(&completionKey, &conclusion, &startValue); err != nil {
			return ExternalCheckHistory{}, err
		}
		completed, err := time.Parse(nativeTimeLayout, completionKey)
		if err != nil {
			return ExternalCheckHistory{}, fmt.Errorf("decode check completion time: %w", err)
		}
		if completed.Before(from) || !completed.Before(until) {
			continue
		}
		point := &history.Points[int(completed.Sub(from)/bucket)]
		point.Completed++
		history.Completed++
		if conclusion == "failure" {
			point.Failed++
			history.Failed++
		}
		if conclusion != "skipped" && startValue.Valid {
			started, err := time.Parse(time.RFC3339Nano, startValue.String)
			if err != nil {
				return ExternalCheckHistory{}, fmt.Errorf("decode check start time: %w", err)
			}
			if !started.IsZero() && !completed.Before(started) {
				durationTotal += float64(completed.Unix()-started.Unix()) + float64(completed.Nanosecond()-started.Nanosecond())/float64(time.Second)
				history.DurationSamples++
			}
		}
	}
	if err := rows.Err(); err != nil {
		return ExternalCheckHistory{}, err
	}
	if history.DurationSamples > 0 {
		average := durationTotal / float64(history.DurationSamples)
		history.AvgDurationSeconds = &average
	}
	return history, nil
}
