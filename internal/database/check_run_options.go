package database

import (
	"context"
	"fmt"

	"github.com/gateixeira/live-actions/models"
)

const checkOptionLimit = 500

// GetCheckRunOptions discovers repository and app IDs from retained evidence.
// Labels are descriptive only; the identity is never derived from the name.
// Options can include historical providers and are independent of pagination.
func (db *DBWrapper) GetCheckRunOptions(ctx context.Context) (models.CheckRunOptions, error) {
	options := models.CheckRunOptions{
		Repositories: make([]models.CheckRunOption, 0),
		Providers:    make([]models.CheckRunOption, 0),
	}
	rows, err := db.readDB.QueryContext(ctx, `
		WITH candidates AS (
			SELECT 'repo' AS kind, repository_id AS identity,
				json_extract(snapshot, '$.repository.full_name') AS label, received_at_ms, id, 'check' AS source
			FROM check_run_observations
			UNION ALL
			SELECT 'repo', repository_id,
				json_extract(snapshot, '$.repository.full_name'), received_at_ms, id, 'status'
			FROM commit_status_observations
			UNION ALL
			SELECT 'app',
				CASE WHEN COALESCE(json_extract(snapshot, '$.check_run.app.id'), 0) > 0
					THEN json_extract(snapshot, '$.check_run.app.id') ELSE -1 END,
				COALESCE(NULLIF(json_extract(snapshot, '$.check_run.app.name'), ''),
					NULLIF(json_extract(snapshot, '$.check_run.app.slug'), ''), ''), received_at_ms, id, 'check'
			FROM check_run_observations
		), ranked AS (
			SELECT *, ROW_NUMBER() OVER (
				PARTITION BY kind, identity ORDER BY (label <> '') DESC, received_at_ms DESC, id DESC, source DESC
			) AS rank FROM candidates
		), ordered AS (
			SELECT *, ROW_NUMBER() OVER (PARTITION BY kind ORDER BY label COLLATE NOCASE, identity) AS position
			FROM ranked WHERE rank = 1
		)
		SELECT kind, identity, label FROM ordered WHERE position <= ?
		ORDER BY kind, position`, checkOptionLimit+1)
	if err != nil {
		return models.CheckRunOptions{}, fmt.Errorf("discover check options: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var kind string
		var option models.CheckRunOption
		if err := rows.Scan(&kind, &option.ID, &option.Label); err != nil {
			return models.CheckRunOptions{}, err
		}
		target := &options.Repositories
		if kind == "app" {
			target = &options.Providers
			if option.ID == -1 {
				option.Label = "Unidentified provider"
			} else if option.Label == "" {
				option.Label = fmt.Sprintf("App #%d", option.ID)
			}
		}
		if len(*target) == checkOptionLimit {
			options.Truncated = true
			continue
		}
		*target = append(*target, option)
	}
	return options, rows.Err()
}
