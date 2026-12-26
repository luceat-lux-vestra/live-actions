package database

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func BenchmarkExternalCheckScheduledPages(b *testing.B) {
	db := newTestDBAtVersion(b, 18)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	tx, err := db.writeDB.BeginTx(ctx, nil)
	require.NoError(b, err)
	for id := int64(1); id <= 6000; id++ {
		event := verificationFixture(id)
		snapshot, err := json.Marshal(event)
		require.NoError(b, err)
		received := now.Add(-48 * time.Hour)
		if id >= 5999 {
			received = now.Add(-2 * time.Hour)
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO check_run_observations(repository_id,check_run_id,delivery_id,received_at_ms,snapshot,event_time)
            VALUES (?,?,?,?,?,NULL)`, event.Repository.ID, id, "receipt", received.UnixMilli(), string(snapshot))
		require.NoError(b, err)
	}
	require.NoError(b, tx.Commit())
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(b, err)
	for _, lane := range []struct {
		name          string
		prioritySince time.Time
		first         int64
		count         int
	}{
		{"history", time.Time{}, 1, 20},
		{"priority", now.Add(-3 * time.Hour), 5999, 2},
	} {
		b.Run(lane.name, func(b *testing.B) {
			p := ExternalCheckVerificationSchedule{TerminalBefore: now.Add(-24 * time.Hour), ObsoleteBefore: now.Add(-time.Hour), PrioritySince: lane.prioritySince}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				page, err := db.ListExternalCheckScheduledCandidates(ctx, now.Add(-time.Hour), now, 0, upper, 20, true, p)
				require.NoError(b, err)
				require.Len(b, page, lane.count)
				require.Equal(b, lane.first, page[0].State.Observation.Event.CheckRun.ID)
			}
		})
	}
}
