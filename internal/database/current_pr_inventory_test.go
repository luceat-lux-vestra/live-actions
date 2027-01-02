package database

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestCurrentPRRepositoryInventoryUsesIDsAndExplicitUnboundScope(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC()
	event := checkObservationEvent(12, 41, "created", "queued")
	event.Repository.FullName = "owner/old"
	_, err := db.StoreCheckRunObservation(ctx, event, "old", now)
	require.NoError(t, err)
	event.Repository.FullName = "owner/renamed"
	_, err = db.StoreCheckRunObservation(ctx, event, "new", now.Add(time.Second))
	require.NoError(t, err)
	_, err = db.writeDB.ExecContext(ctx, `INSERT INTO workflow_runs(id,name,status,repository,created_at)VALUES(1,'run','completed','owner/legacy','2026-01-01')`)
	require.NoError(t, err)
	_, err = db.writeDB.ExecContext(ctx, `INSERT INTO review_activity(repository_id,repository_name,pr_number,provider,actor,kind,mode,event_type,source_id,occurred_at_ms,received_at_ms,delivery_id) VALUES(15,'owner/review-only',1,'unspecified','actor','review','unknown','pull_request_review',1,1,1,'review-fixture')`)
	require.NoError(t, err)
	status := models.CommitStatusEvent{ID: 1, Repository: models.CheckRepository{ID: 14, FullName: "owner/status-only"}, SHA: "0123456789012345678901234567890123456789", Context: "arbitrary/new-status", State: "pending", CreatedAt: now}
	_, err = db.StoreCommitStatusObservation(ctx, status, "status-fixture", now)
	require.NoError(t, err)
	inventory, err := db.ListCurrentPRRepositoryInventory(ctx, []string{"OWNER/RENAMED", "owner/configured", "OWNER/CONFIGURED"})
	require.NoError(t, err)
	require.False(t, inventory.Truncated)
	require.Len(t, inventory.Repositories, 3)
	require.Equal(t, int64(12), inventory.Repositories[0].ID)
	require.Equal(t, "owner/renamed", inventory.Repositories[0].Name)
	require.Equal(t, int64(2), inventory.Repositories[0].CheckRevision)
	require.Equal(t, int64(14), inventory.Repositories[1].ID)
	require.Positive(t, inventory.Repositories[1].StatusRevision)
	require.Equal(t, int64(15), inventory.Repositories[2].ID)
	require.Equal(t, []string{"owner/configured", "owner/legacy"}, inventory.UnboundNames)
}

func TestCurrentPRRepositoryInventoryTruncationIsExplicit(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC()
	for i := 1; i <= currentPRInventoryLimit+1; i++ {
		event := checkObservationEvent(int64(i), 1, "created", "queued")
		_, err := db.StoreCheckRunObservation(ctx, event, "fixture", now)
		require.NoError(t, err)
	}
	inventory, err := db.ListCurrentPRRepositoryInventory(ctx, nil)
	require.NoError(t, err)
	require.True(t, inventory.Truncated)
	require.Len(t, inventory.Repositories, currentPRInventoryLimit)
}

func TestCurrentAppOwnershipUsesExactRecentAdmittedMetadata(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC()
	app := func(id int64, slug, owner string) *models.CheckApp {
		a := &models.CheckApp{ID: id, Slug: slug}
		if owner != "" {
			a.Owner = &struct {
				Login string `json:"login"`
			}{Login: owner}
		}
		return a
	}
	for i, tc := range []struct {
		app   *models.CheckApp
		stamp time.Time
	}{
		{app(9, "github-actions", "github"), now.Add(-time.Hour)},
		{app(9, "github-actions", "github"), now},
		{app(10, "conflict", "owner"), now},
		{app(10, "conflict", "other"), now},
		{app(11, "absent", ""), now},
		{app(12, "expired", "owner"), now.Add(-48 * time.Hour)},
	} {
		event := checkObservationEvent(1, int64(100+i), "created", "queued")
		event.CheckRun.App = tc.app
		_, err := db.StoreCheckRunObservation(ctx, event, fmt.Sprint(i), tc.stamp)
		require.NoError(t, err)
	}
	got, err := db.ListCurrentAppOwnership(ctx, now.Add(-24*time.Hour))
	require.NoError(t, err)
	require.Equal(t, []CurrentAppOwnership{{ID: 9, Slug: "github-actions", Owner: "github"}}, got)
}
