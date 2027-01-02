package database

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestNativeStateFilterStorageUnicode(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	for i, value := range []string{strings.Repeat("界", models.NativeStateFilterLimit), strings.Repeat("😀", models.NativeStateFilterLimit)} {
		id := int64(i + 1)
		check := checkObservationEvent(12, id, "created", value)
		_, err := db.StoreCheckRunObservation(ctx, check, "unicode-check", now)
		require.NoError(t, err)
		checks, err := db.ListCheckRunStates(ctx, models.CheckRunFilter{Status: value, Limit: 10})
		require.NoError(t, err)
		require.Len(t, checks, 1)
		require.Equal(t, value, checks[0].Observation.Event.CheckRun.Status)

		status := models.CommitStatusEvent{
			ID: id, Repository: models.CheckRepository{ID: 12, FullName: "owner/repo"},
			SHA: "0123456789012345678901234567890123456789", Context: value,
			State: value, CreatedAt: now,
		}
		_, err = db.StoreCommitStatusObservation(ctx, status, "unicode-status", now)
		require.NoError(t, err)
		statuses, err := db.ListCommitStatusStates(ctx, models.CommitStatusFilter{State: value, Limit: 10})
		require.NoError(t, err)
		require.Len(t, statuses, 1)
		require.Equal(t, value, statuses[0].Event.State)
	}
	for _, value := range []string{strings.Repeat("界", models.NativeStateFilterLimit+1), strings.Repeat("a", models.NativeStateFilterLimit+1), string([]byte{0xff})} {
		_, err := db.ListCheckRunStates(ctx, models.CheckRunFilter{Status: value, Limit: 10})
		require.Error(t, err)
		_, err = db.ListCommitStatusStates(ctx, models.CommitStatusFilter{State: value, Limit: 10})
		require.Error(t, err)
	}
}
