package database

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestCommitStatusSummaryUsesLatestPublication(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	old := now.Add(-2 * time.Hour)
	add := func(repo, id int64, contextName, state string, at time.Time) {
		t.Helper()
		event := models.CommitStatusEvent{
			ID: id, Repository: models.CheckRepository{ID: repo, FullName: "owner/repo"},
			SHA: "0123456789012345678901234567890123456789", Context: contextName,
			State: state, CreatedAt: at,
		}
		_, err := db.StoreCommitStatusObservation(ctx, event, fmt.Sprint(id), now)
		require.NoError(t, err)
	}
	add(12, 2, "CI/Build", "success", now)
	add(12, 1, "ci/build", "pending", old)
	add(12, 3, "quality", "pending", now)
	add(12, 4, "security", "pending", old)
	add(12, 5, "deploy", "failure", now)
	add(12, 6, "analysis", "error", now)
	add(12, 7, "custom", "new-state", now)
	add(13, 8, "ci/build", "pending", now)
	got, err := db.SummarizeCommitStatuses(ctx, 12, "", now.Add(-time.Hour))
	require.NoError(t, err)
	require.Equal(t, CommitStatusSummary{Pending: 1, Stale: 1, Success: 1, Failure: 1, Error: 1, Unknown: 1}, got)
	got, err = db.SummarizeCommitStatuses(ctx, 0, "CI/BUILD", now.Add(-time.Hour))
	require.NoError(t, err)
	require.Equal(t, CommitStatusSummary{Pending: 1, Success: 1}, got)
}

func TestReviewEvidenceSummaryDoesNotMatchRequestsToBotSignals(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	until := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	from := until.Add(-24 * time.Hour)
	add := func(id int64, actor, provider, kind string, at time.Time) {
		t.Helper()
		a := models.ReviewActivity{
			Repository: models.CheckRepository{ID: 1, FullName: "owner/repo"}, PR: 2,
			Actor: actor, Provider: provider, Kind: kind, EventType: "issue_comment",
			SourceID: id, OccurredAt: at, ReceivedAt: until,
		}
		_, err := db.StoreReviewActivity(ctx, a, fmt.Sprint(id))
		require.NoError(t, err)
	}
	add(1, "owner", "Unclassified", "requested", from)
	add(2, "owner", "Unclassified", "requested", from.Add(time.Hour))
	add(3, "custom[bot]", "Unclassified", "progress_observed", from.Add(2*time.Hour))
	add(4, "custom[bot]", "PR-Agent", "review_published", from.Add(3*time.Hour))
	add(5, "coderabbitai[bot]", "CodeRabbit", "rate_limit_observed", from.Add(4*time.Hour))
	add(6, "custom[bot]", "PR-Agent", "failure_reported", from.Add(2*time.Hour))
	add(7, "owner", "Unclassified", "requested", from.Add(-time.Millisecond))
	add(8, "owner", "Unclassified", "requested", until)
	add(4, "custom[bot]", "PR-Agent", "review_published", from.Add(3*time.Hour))
	got, err := db.SummarizeReviewActivity(ctx, from, until)
	require.NoError(t, err)
	require.EqualValues(t, 2, got.Requested)
	require.EqualValues(t, 1, got.ProgressObserved)
	require.EqualValues(t, 1, got.ReviewPublished)
	require.EqualValues(t, 1, got.RateLimitObserved)
	require.EqualValues(t, 1, got.FailureReported)
	require.Len(t, got.Latest, 4)
	require.Equal(t, "rate_limit_observed", got.Latest[0].Kind)
	require.Equal(t, "review_published", got.Latest[1].Kind)
	require.Equal(t, "Unclassified", got.Latest[2].Provider)
	require.EqualValues(t, 2, got.Latest[3].SourceID)
}
