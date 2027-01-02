package database

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/models"
)

// CommitStatusSummary counts streams, not executions or provider identities.
type CommitStatusSummary struct {
	Pending int64 `json:"pending"`
	Stale   int64 `json:"stale"`
	Success int64 `json:"success"`
	Failure int64 `json:"failure"`
	Error   int64 `json:"error"`
	Unknown int64 `json:"unknown"`
}

func (db *DBWrapper) SummarizeCommitStatuses(ctx context.Context, repositoryID int64, contextName string, cutoff time.Time) (CommitStatusSummary, error) {
	var summary CommitStatusSummary
	if repositoryID < 0 || !models.ValidCommitStatusContextFilter(contextName) || cutoff.IsZero() {
		return summary, fmt.Errorf("invalid commit status summary scope")
	}
	err := db.readDB.QueryRowContext(ctx, `
		WITH representatives AS MATERIALIZED (
			SELECT chosen.created_at, json_extract(chosen.snapshot, '$.state') AS state
			FROM commit_status_observations first
			JOIN commit_status_observations chosen ON chosen.id = (
				SELECT candidate.id FROM commit_status_observations candidate
				WHERE candidate.repository_id = first.repository_id
					AND candidate.commit_sha = first.commit_sha AND candidate.context_key = first.context_key
				ORDER BY candidate.created_at DESC, candidate.status_id DESC LIMIT 1
			)
			WHERE (? = 0 OR first.repository_id = ?)
				AND (? = '' OR first.context_key = ?)
				AND NOT EXISTS (
					SELECT 1 FROM commit_status_observations earlier
					WHERE earlier.repository_id = first.repository_id
						AND earlier.commit_sha = first.commit_sha AND earlier.context_key = first.context_key
						AND earlier.id < first.id
				)
		)
		SELECT COALESCE(SUM(state = 'pending' AND created_at >= ?), 0),
			COALESCE(SUM(state = 'pending' AND created_at < ?), 0),
			COALESCE(SUM(state = 'success'), 0), COALESCE(SUM(state = 'failure'), 0),
			COALESCE(SUM(state = 'error'), 0),
			COALESCE(SUM(state NOT IN ('pending', 'success', 'failure', 'error')), 0)
		FROM representatives`, repositoryID, repositoryID, contextName, strings.ToLower(contextName),
		cutoff.UTC().Format(nativeTimeLayout), cutoff.UTC().Format(nativeTimeLayout)).Scan(
		&summary.Pending, &summary.Stale, &summary.Success, &summary.Failure, &summary.Error, &summary.Unknown)
	if err != nil {
		return CommitStatusSummary{}, fmt.Errorf("summarize commit statuses: %w", err)
	}
	return summary, nil
}

const reviewSignalPreviewLimit = 25

// ReviewActivitySummary counts observed evidence, not review executions.
type ReviewActivitySummary struct {
	From              time.Time               `json:"from"`
	Until             time.Time               `json:"until"`
	Requested         int64                   `json:"requested"`
	ProgressObserved  int64                   `json:"progress_observed"`
	ReviewPublished   int64                   `json:"review_published"`
	RateLimitObserved int64                   `json:"rate_limit_observed"`
	FailureReported   int64                   `json:"failure_reported"`
	Other             int64                   `json:"other"`
	Latest            []models.ReviewActivity `json:"latest"`
}

// SummarizeReviewActivity counts all classified evidence in a bounded
// occurrence window. The latest signal preview keeps actors separate: it
// cannot attribute a bot response to a human request or another bot.
func (db *DBWrapper) SummarizeReviewActivity(ctx context.Context, from, until time.Time) (ReviewActivitySummary, error) {
	if from.IsZero() || !until.After(from) || until.Sub(from) > 24*time.Hour {
		return ReviewActivitySummary{}, fmt.Errorf("invalid review evidence window")
	}
	summary := ReviewActivitySummary{From: from.UTC(), Until: until.UTC()}
	var preview string
	err := db.readDB.QueryRowContext(ctx, `
		WITH evidence AS MATERIALIZED (
			SELECT * FROM review_activity WHERE occurred_at_ms >= ? AND occurred_at_ms < ?
		), ranked AS (
			SELECT *, ROW_NUMBER() OVER (
				PARTITION BY repository_id, pr_number, provider, actor
				ORDER BY occurred_at_ms DESC, id DESC
			) AS position FROM evidence
		)
		SELECT COALESCE(SUM(kind = 'requested'), 0),
			COALESCE(SUM(kind = 'progress_observed'), 0),
			COALESCE(SUM(kind = 'review_published'), 0),
			COALESCE(SUM(kind = 'rate_limit_observed'), 0),
			COALESCE(SUM(kind = 'failure_reported'), 0),
			COALESCE(SUM(kind NOT IN ('requested', 'progress_observed', 'review_published', 'rate_limit_observed', 'failure_reported')), 0),
			(SELECT json_group_array(json_object(
				'id', id, 'repository', json_object('id', repository_id, 'full_name', repository_name),
				'pr', pr_number, 'provider', provider, 'actor', actor, 'kind', kind, 'mode', mode,
				'event_type', event_type, 'source_id', source_id,
				'occurred_at', strftime('%Y-%m-%dT%H:%M:%fZ', occurred_at_ms / 1000.0, 'unixepoch'),
				'received_at', strftime('%Y-%m-%dT%H:%M:%fZ', received_at_ms / 1000.0, 'unixepoch')
			)) FROM (SELECT * FROM ranked WHERE position = 1 ORDER BY occurred_at_ms DESC, id DESC LIMIT ?))
		FROM evidence`, from.UnixMilli(), until.UnixMilli(), reviewSignalPreviewLimit).Scan(
		&summary.Requested, &summary.ProgressObserved, &summary.ReviewPublished,
		&summary.RateLimitObserved, &summary.FailureReported, &summary.Other, &preview)
	if err != nil {
		return ReviewActivitySummary{}, fmt.Errorf("summarize review evidence: %w", err)
	}
	if err := json.Unmarshal([]byte(preview), &summary.Latest); err != nil {
		return ReviewActivitySummary{}, fmt.Errorf("decode review signal preview: %w", err)
	}
	return summary, nil
}
