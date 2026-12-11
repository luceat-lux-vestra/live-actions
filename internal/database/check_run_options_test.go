package database

import (
	"context"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestGetCheckRunOptionsUsesStableIdentities(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	for _, id := range []int64{88, 99} {
		event := checkObservationEvent(12, id, "created", "queued")
		event.CheckRun.App = &models.CheckApp{ID: id, Name: "Same label"}
		_, err := db.StoreCheckRunObservation(ctx, event, "created", now)
		require.NoError(t, err)
	}
	event := checkObservationEvent(13, 1, "created", "queued")
	event.Repository.FullName = "other/repo"
	_, err := db.StoreCheckRunObservation(ctx, event, "unknown", now)
	require.NoError(t, err)
	options, err := db.GetCheckRunOptions(ctx)
	require.NoError(t, err)
	require.Len(t, options.Repositories, 2)
	require.Len(t, options.Providers, 3)
	require.Contains(t, options.Providers, models.CheckRunOption{ID: 88, Label: "Same label"})
	require.Contains(t, options.Providers, models.CheckRunOption{ID: 99, Label: "Same label"})
	require.Contains(t, options.Providers, models.CheckRunOption{ID: -1, Label: "Unidentified provider"})
	require.False(t, options.Truncated)
}
