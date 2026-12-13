package database

import (
	"context"
	"time"

	"github.com/gateixeira/live-actions/models"
)

// StoreReviewActivity inserts classified evidence without retaining raw text.
func (db *DBWrapper) StoreReviewActivity(ctx context.Context, a models.ReviewActivity, deliveryID string) (bool, error) {
	result, err := db.writeDB.ExecContext(ctx, `INSERT INTO review_activity
		(repository_id, repository_name, pr_number, provider, actor, kind, mode, event_type, source_id, occurred_at_ms, received_at_ms, delivery_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
		a.Repository.ID, a.Repository.FullName, a.PR, a.Provider, a.Actor, a.Kind, a.Mode, a.EventType, a.SourceID,
		a.OccurredAt.UnixMilli(), a.ReceivedAt.UnixMilli(), deliveryID)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

// ListReviewActivity pages by immutable local observation ID, not inferred lifecycle order.
func (db *DBWrapper) ListReviewActivity(ctx context.Context, beforeID int64, limit int) ([]models.ReviewActivity, error) {
	query := `SELECT id, repository_id, repository_name, pr_number, provider, actor, kind, mode, event_type, source_id, occurred_at_ms, received_at_ms
		FROM review_activity`
	var args []any
	if beforeID != 0 {
		query += ` WHERE id < ?`
		args = append(args, beforeID)
	}
	query += ` ORDER BY id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := db.readDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]models.ReviewActivity, 0)
	for rows.Next() {
		var a models.ReviewActivity
		var occurred, received int64
		if err := rows.Scan(&a.ID, &a.Repository.ID, &a.Repository.FullName, &a.PR, &a.Provider, &a.Actor, &a.Kind, &a.Mode, &a.EventType, &a.SourceID, &occurred, &received); err != nil {
			return nil, err
		}
		a.OccurredAt, a.ReceivedAt = time.UnixMilli(occurred).UTC(), time.UnixMilli(received).UTC()
		out = append(out, a)
	}
	return out, rows.Err()
}
