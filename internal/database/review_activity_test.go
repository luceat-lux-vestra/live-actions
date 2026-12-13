package database

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestReviewActivityRetentionAndPagination(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	a := models.ReviewActivity{
		Repository: models.CheckRepository{ID: 1, FullName: "owner/repo"},
		PR: 2, Provider: "Unclassified", Actor: "owner", Kind: "requested",
		EventType: "issue_comment", SourceID: 3, OccurredAt: now, ReceivedAt: now,
	}
	ok, err := db.StoreReviewActivity(ctx, a, "first")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = db.StoreReviewActivity(ctx, a, "redelivery")
	require.NoError(t, err)
	require.False(t, ok)

	a.SourceID = 4
	a.ReceivedAt = now.Add(-48 * time.Hour)
	ok, err = db.StoreReviewActivity(ctx, a, "old")
	require.NoError(t, err)
	require.True(t, ok)

	rows, err := db.ListReviewActivity(ctx, 0, 1)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, int64(4), rows[0].SourceID)
	rows, err = db.ListReviewActivity(ctx, rows[0].ID, 1)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, int64(3), rows[0].SourceID)

	_, _, _, err = db.CleanupOldData(ctx, 24*time.Hour)
	require.NoError(t, err)
	rows, err = db.ListReviewActivity(ctx, 0, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, now, rows[0].ReceivedAt)
}

func TestSubmittedReviewIdentityIgnoresAliasChanges(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	a := models.ReviewActivity{
		Repository: models.CheckRepository{ID: 1, FullName: "owner/repo"},
		PR: 2, Provider: "First alias", Actor: "bot[bot]", Kind: "review_published",
		EventType: "pull_request_review", SourceID: 3, OccurredAt: now, ReceivedAt: now,
	}
	ok, err := db.StoreReviewActivity(ctx, a, "first")
	require.NoError(t, err)
	require.True(t, ok)
	a.Provider = a.Actor
	a.ReceivedAt = now.Add(time.Minute)
	ok, err = db.StoreReviewActivity(ctx, a, "redelivery")
	require.NoError(t, err)
	require.False(t, ok)
	rows, err := db.ListReviewActivity(ctx, 0, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "First alias", rows[0].Provider)
	require.Equal(t, now, rows[0].ReceivedAt)
}

func TestReviewActivityCursorPages(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	a := models.ReviewActivity{
		Repository: models.CheckRepository{ID: 1, FullName: "owner/repo"},
		PR: 2, Provider: "Unclassified", Actor: "owner", Kind: "requested",
		EventType: "issue_comment", OccurredAt: now, ReceivedAt: now,
	}
	for _, sourceID := range []int64{10, 20, 30, 40, 50} {
		a.SourceID = sourceID
		ok, err := db.StoreReviewActivity(ctx, a, strconv.FormatInt(sourceID, 10))
		require.NoError(t, err)
		require.True(t, ok)
	}

	var cursor int64
	for _, expected := range [][]int64{{50, 40}, {30, 20}, {10}, {}} {
		rows, err := db.ListReviewActivity(ctx, cursor, 2)
		require.NoError(t, err)
		require.Len(t, rows, len(expected))
		for i, row := range rows {
			require.Equal(t, expected[i], row.SourceID)
			if cursor != 0 {
				require.Less(t, row.ID, cursor)
			}
			cursor = row.ID
		}
	}
}
