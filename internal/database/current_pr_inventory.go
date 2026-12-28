package database

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
)

// CurrentPRRepository is a stable numeric identity from admitted local evidence.
// Its revisions are monotonic observation IDs within their respective tables.
// Name is a lookup hint, never the repository identity.
type CurrentPRRepository struct {
	ID                            int64
	Name                          string
	CheckRevision, StatusRevision int64
}

// CurrentPRRepositoryInventory is explicitly bounded. A name-only repository
// has no admitted numeric identity and must not be silently counted as empty.
type CurrentPRRepositoryInventory struct {
	Repositories []CurrentPRRepository
	UnboundNames []string
	Truncated    bool
}

const currentPRInventoryLimit = 128

// ListCurrentPRRepositoryInventory is separate from the cached filter options:
// it reports truncation and name-only workflow/configured repositories. No raw
// webhook bodies are read and no authority is inferred from a repository name.
func (db *DBWrapper) ListCurrentPRRepositoryInventory(ctx context.Context, configured []string) (CurrentPRRepositoryInventory, error) {
	const identities = `
        WITH evidence AS (
            SELECT repository_id AS identity, json_extract(snapshot, '$.repository.full_name') AS name,
                received_at_ms, id, 'check' AS source
            FROM check_run_observations
            UNION ALL
            SELECT repository_id, json_extract(snapshot, '$.repository.full_name'), received_at_ms, id, 'status'
            FROM commit_status_observations
            UNION ALL
            SELECT repository_id, repository_name, received_at_ms, id, 'review'
            FROM review_activity
        ), ranked AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY identity ORDER BY received_at_ms DESC,id DESC,source DESC) AS rank,
                MAX(CASE WHEN source='check' THEN id ELSE 0 END) OVER (PARTITION BY identity) AS check_revision,
                MAX(CASE WHEN source='status' THEN id ELSE 0 END) OVER (PARTITION BY identity) AS status_revision
            FROM evidence
        )
        SELECT identity, name, check_revision, status_revision FROM ranked
        WHERE rank=1 ORDER BY identity LIMIT ?`
	inventory := CurrentPRRepositoryInventory{
		Repositories: []CurrentPRRepository{}, UnboundNames: []string{},
	}
	tx, err := db.readDB.BeginTx(ctx, nil)
	if err != nil {
		return inventory, err
	}
	// Best-effort cleanup for a read-only transaction; after Commit,
	// Rollback returns sql.ErrTxDone. The primary query/commit error wins.
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.QueryContext(ctx, identities, currentPRInventoryLimit+1)
	if err != nil {
		return inventory, fmt.Errorf("discover current PR repositories: %w", err)
	}
	for rows.Next() {
		var repo CurrentPRRepository
		if err := rows.Scan(&repo.ID, &repo.Name, &repo.CheckRevision, &repo.StatusRevision); err != nil {
			rows.Close()
			return inventory, err
		}
		if len(inventory.Repositories) == currentPRInventoryLimit {
			inventory.Truncated = true
			break
		}
		inventory.Repositories = append(inventory.Repositories, repo)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return inventory, err
	}
	if err := rows.Close(); err != nil {
		return inventory, err
	}
	// A separate explicit name-only set prevents absence from being inferred
	// for configured repositories without checks and legacy workflow-only rows.
	rows, err = tx.QueryContext(ctx, `SELECT DISTINCT repository FROM workflow_runs
        WHERE repository IS NOT NULL AND repository <> '' ORDER BY repository LIMIT ?`, currentPRInventoryLimit+1)
	if err != nil {
		return inventory, err
	}
	names := append([]string(nil), configured...)
	n := 0
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return inventory, err
		}
		n++
		if n > currentPRInventoryLimit {
			inventory.Truncated = true
			break
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return inventory, err
	}
	if err := rows.Close(); err != nil {
		return inventory, err
	}
	if err := tx.Commit(); err != nil {
		return inventory, err
	}
	inventory.retainUnbound(names)
	return inventory, nil
}

func (inventory *CurrentPRRepositoryInventory) retainUnbound(names []string) {
	known := make(map[string]bool, len(inventory.Repositories))
	for _, r := range inventory.Repositories {
		known[strings.ToLower(r.Name)] = true
	}
	unbound := make(map[string]string)
	for _, name := range names {
		name = strings.TrimSpace(name)
		key := strings.ToLower(name)
		if key == "" || known[key] {
			continue
		}
		if _, seen := unbound[key]; seen {
			continue
		}
		if len(unbound) >= currentPRInventoryLimit {
			inventory.Truncated = true
			break
		}
		unbound[key] = name
	}
	for _, name := range unbound {
		inventory.UnboundNames = append(inventory.UnboundNames, name)
	}
	sort.Strings(inventory.UnboundNames)
}

// CurrentAppOwnership is exact admitted metadata from recent check events.
// A missing or contradictory owner/slug is omitted, never inferred.
type CurrentAppOwnership struct {
	ID          int64
	Slug, Owner string
}

// ListCurrentAppOwnership is intentionally a local evidence lookup. It does
// not query app providers or interpret a display name/slug alone as ownership.
func (db *DBWrapper) ListCurrentAppOwnership(ctx context.Context, cutoff time.Time) ([]CurrentAppOwnership, error) {
	rows, err := db.readDB.QueryContext(ctx, `
        WITH apps AS (
            SELECT json_extract(snapshot,'$.check_run.app.id') AS app_id,
                COALESCE(json_extract(snapshot,'$.check_run.app.slug'),'') AS slug,
                COALESCE(json_extract(snapshot,'$.check_run.app.owner.login'),'') AS owner
            FROM check_run_observations WHERE received_at_ms >= ?
        )
        SELECT app_id,MIN(slug),MIN(owner)
        FROM apps WHERE app_id > 0
        GROUP BY app_id
        HAVING MIN(slug)=MAX(slug) AND MIN(owner)=MAX(owner)
            AND MIN(slug) <> '' AND MIN(owner) <> ''
        ORDER BY app_id LIMIT ?`, cutoff.UnixMilli(), currentPRInventoryLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []CurrentAppOwnership{}
	for rows.Next() {
		var a CurrentAppOwnership
		if err := rows.Scan(&a.ID, &a.Slug, &a.Owner); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}
