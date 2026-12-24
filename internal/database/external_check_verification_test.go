package database

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func verificationFixture(id int64) models.CheckRunEvent {
	event := checkObservationEvent(12, id, "created", "in_progress")
	event.CheckRun.App = &models.CheckApp{ID: 88, Slug: "review-app"}
	return event
}

func resultForCandidate(c ExternalCheckVerificationCandidate, now time.Time) models.ExternalCheckVerification {
	event := c.State.Observation.Event
	done := now.Add(-time.Minute)
	return models.ExternalCheckVerification{
		RepositoryID: event.Repository.ID, CheckRunID: event.CheckRun.ID, AppID: event.CheckRun.App.ID,
		HeadSHA: event.CheckRun.HeadSHA, FirstObservation: c.State.FirstObservationID, ObservationID: c.State.Observation.ID,
		ObservationRevision: c.Revision, LastReceivedAt: c.State.LastReceivedAt, VerifiedAt: now,
		Status: "completed", Conclusion: "failure", CompletedAt: &done,
	}
}

func TestExternalCheckVerificationSeparateMonotoneRevision(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	received := now.Add(-2 * time.Hour)
	event := verificationFixture(41)
	_, err := db.StoreCheckRunObservation(ctx, event, "z-created", received)
	require.NoError(t, err)
	// Distinct but identical observations with the same receipt millisecond.
	// The representative and receipt time do not change; revision MUST change.
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	page, err := db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now.Add(-time.Hour), 0, upper, 10, true)
	require.NoError(t, err)
	require.Len(t, page, 1)
	candidate := page[0]
	summaryBefore, err := db.SummarizeExternalChecks(ctx, 12, 88, true, now.Add(-time.Hour))
	require.NoError(t, err)
	historyBefore, err := db.GetExternalCheckHistory(ctx, 12, 88, true, now.Add(-time.Hour), now, time.Hour)
	require.NoError(t, err)
	verified := resultForCandidate(candidate, now)
	wrote, err := db.StoreExternalCheckVerification(ctx, candidate, verified)
	require.NoError(t, err)
	require.True(t, wrote)
	invalid := verified
	invalid.Status = "in_progress" // contradictory completed fields
	wrote, err = db.StoreExternalCheckVerification(ctx, candidate, invalid)
	require.Error(t, err)
	require.False(t, wrote)
	actual, err := db.GetExternalCheckVerification(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, verified, actual)
	summaryAfter, err := db.SummarizeExternalChecks(ctx, 12, 88, true, now.Add(-time.Hour))
	require.NoError(t, err)
	require.Equal(t, summaryBefore, summaryAfter)
	historyAfter, err := db.GetExternalCheckHistory(ctx, 12, 88, true, now.Add(-time.Hour), now, time.Hour)
	require.NoError(t, err)
	require.Equal(t, historyBefore, historyAfter, "API verification must never become a historical completion")
	observed, err := db.GetCheckRunState(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, "in_progress", observed.Observation.Event.CheckRun.Status)
	counts, err := db.ListCheckRunObservations(ctx, 12, 41, 0, 10)
	require.NoError(t, err)
	require.Len(t, counts, 1)
	running, queued, err := db.GetCurrentJobCounts(ctx)
	require.NoError(t, err)
	require.Zero(t, running)
	require.Zero(t, queued)
	page, err = db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now.Add(-time.Hour), 0, upper, 10, true)
	require.NoError(t, err)
	require.Empty(t, page, "fresh same-revision API snapshot not eligible")
	_, err = db.StoreCheckRunObservation(ctx, event, "a-delayed", received)
	require.NoError(t, err)
	_, err = db.GetExternalCheckVerification(ctx, 12, 41)
	require.ErrorIs(t, err, sql.ErrNoRows)
	wrote, err = db.StoreExternalCheckVerification(ctx, candidate, resultForCandidate(candidate, now.Add(time.Minute)))
	require.NoError(t, err)
	require.False(t, wrote, "same receipt time must not let stale candidate write")
	upper, err = db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	page, err = db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now.Add(-time.Hour), 0, upper, 10, true)
	require.NoError(t, err)
	require.Len(t, page, 1)
	next := page[0]
	require.Equal(t, candidate.State.Observation.ID, next.State.Observation.ID)
	require.Equal(t, candidate.State.LastReceivedAt, next.State.LastReceivedAt)
	require.Greater(t, next.Revision, candidate.Revision)
	// The user-visible row APIs must carry both the exact representative ID
	// and monotonic source revision, even when receipt times are equal.
	detail, err := db.GetCheckRunState(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, next.State.Observation.ID, detail.Observation.ID)
	require.Equal(t, next.Revision, detail.ObservationRevision)
	require.Equal(t, candidate.State.LastReceivedAt, detail.LastReceivedAt)
	list, err := db.ListCheckRunStates(ctx, models.CheckRunFilter{RepositoryID: 12, Limit: 10})
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, detail, list[0])
	preview, err := db.SummarizeExternalChecks(ctx, 12, 88, true, now.Add(-time.Hour))
	require.NoError(t, err)
	require.Len(t, preview.Active, 1)
	require.Equal(t, detail.Observation.ID, preview.Active[0].ObservationID)
	require.Equal(t, detail.ObservationRevision, preview.Active[0].ObservationRevision)
	require.Equal(t, detail.LastReceivedAt, preview.Active[0].LastReceivedAt)
	require.Equal(t, summaryBefore.Stale, preview.Stale)
	require.Equal(t, summaryBefore.Completed, preview.Completed)
	newer := resultForCandidate(next, now.Add(2*time.Minute))
	wrote, err = db.StoreExternalCheckVerification(ctx, next, newer)
	require.NoError(t, err)
	require.True(t, wrote)
	wrote, err = db.StoreExternalCheckVerification(ctx, next, resultForCandidate(next, now.Add(time.Minute)))
	require.NoError(t, err)
	require.False(t, wrote, "older API snapshot cannot overwrite current one")
	actual, err = db.GetExternalCheckVerification(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, newer, actual)
	_, _, _, err = db.CleanupOldData(ctx, time.Hour)
	require.NoError(t, err)
	var retained int
	require.NoError(t, db.readDB.QueryRow("SELECT COUNT(*) FROM external_check_verifications").Scan(&retained))
	require.Zero(t, retained, "verification must expire with observation identity")
}

func TestExternalCheckVerificationCandidateFiltersAndFiniteBound(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC()
	old := now.Add(-2 * time.Hour)
	for _, id := range []int64{41, 42, 43, 44, 45} {
		event := verificationFixture(id)
		received := old
		switch id {
		case 42:
			event.CheckRun.App = nil
		case 43:
			event.CheckRun.App.Slug = "github-actions"
			event.CheckRun.App.Owner = &struct {
				Login string `json:"login"`
			}{"github"}
		case 44:
			received = now
		case 45:
			event.Action, event.CheckRun.Status = "completed", "completed"
		}
		_, err := db.StoreCheckRunObservation(ctx, event, "delivery", received)
		require.NoError(t, err)
	}
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	_, err = db.StoreCheckRunObservation(ctx, verificationFixture(46), "new-after-bound", old)
	require.NoError(t, err)
	page, err := db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now, 0, upper, 10, true)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.EqualValues(t, 41, page[0].State.Observation.Event.CheckRun.ID)
	page, err = db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now, 0, upper, 10, false)
	require.NoError(t, err)
	require.Len(t, page, 2)
	require.EqualValues(t, 43, page[1].State.Observation.Event.CheckRun.ID)
}

func TestExternalCheckVerificationMigrationIsAdditive(t *testing.T) {
	db := newTestDBAtVersion(t, 15)
	ctx := context.Background()
	now := time.Now().UTC()
	_, err := db.StoreCheckRunObservation(ctx, verificationFixture(41), "retained", now)
	require.NoError(t, err)
	// Upgrade a genuine v15 database: never delete a marker while later
	// migrations remain applied, because MAX(version) would skip the upgrade.
	require.NoError(t, RunMigrations(db.writeDB))
	var version int
	require.NoError(t, db.readDB.QueryRow("SELECT MAX(version) FROM schema_migrations").Scan(&version))
	require.Equal(t, 17, version)
	observations, err := db.ListCheckRunObservations(ctx, 12, 41, 0, 10)
	require.NoError(t, err)
	require.Len(t, observations, 1)
	_, err = db.GetExternalCheckVerification(ctx, 12, 41)
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func TestExternalCheckVerificationExclusivePageBounds(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Date(2026, time.December, 22, 12, 0, 0, 0, time.UTC)
	old := now.Add(-2 * time.Hour)
	for _, id := range []int64{41, 42, 43} {
		_, err := db.StoreCheckRunObservation(ctx, verificationFixture(id), "fixture", old)
		require.NoError(t, err)
	}
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	first, err := db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now, 0, upper, 1, true)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.EqualValues(t, 41, first[0].State.Observation.Event.CheckRun.ID)
	cursor := first[0].State.FirstObservationID
	require.Positive(t, cursor)
	next, err := db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now, cursor, upper, 2, true)
	require.NoError(t, err)
	require.Len(t, next, 2)
	require.EqualValues(t, 42, next[0].State.Observation.Event.CheckRun.ID)
	require.EqualValues(t, 43, next[1].State.Observation.Event.CheckRun.ID)
	require.Greater(t, next[0].State.FirstObservationID, cursor)
	tail, err := db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now, upper, upper, 2, true)
	require.NoError(t, err)
	require.Empty(t, tail)
	for _, bounds := range []struct {
		after, through int64
		limit          int
	}{
		{after: -1, through: upper, limit: 10},
		{after: cursor, through: cursor - 1, limit: 10},
		{after: cursor, through: upper, limit: 0},
		{after: cursor, through: upper, limit: 101},
	} {
		_, err := db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now, bounds.after, bounds.through, bounds.limit, true)
		require.Error(t, err)
	}
}

func TestExternalCheckVerificationPageSkipsIntrinsicIneligibleEvidence(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Date(2026, time.December, 22, 12, 0, 0, 0, time.UTC)
	old := now.Add(-2 * time.Hour)
	for _, id := range []int64{41, 42, 43, 44, 45} {
		event := verificationFixture(id)
		event.CheckRun.StartedAt = &old
		switch id {
		case 42:
			event.CheckRun.Conclusion = "neutral"
		case 43:
			event.CheckRun.CompletedAt = &old
		}
		_, err := db.StoreCheckRunObservation(ctx, event, "fixture", old)
		require.NoError(t, err)
	}
	// An identity with contradictory observations at the same native
	// timestamp remains uncertain, even if its representative is nonterminal.
	conflict := verificationFixture(41)
	conflict.CheckRun.Status = "queued"
	conflict.CheckRun.StartedAt = &old
	_, err := db.StoreCheckRunObservation(ctx, conflict, "alternate", old)
	require.NoError(t, err)
	uncertain, err := db.GetCheckRunState(ctx, 12, 41)
	require.NoError(t, err)
	require.True(t, uncertain.OrderingUncertain)
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	_, err = db.StoreCheckRunObservation(ctx, verificationFixture(46), "beyond-bound", old)
	require.NoError(t, err)
	summary, err := db.SummarizeExternalChecks(ctx, 12, 88, true, now.Add(-time.Hour))
	require.NoError(t, err)
	first, err := db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now, 0, upper, 1, true)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.EqualValues(t, 44, first[0].State.Observation.Event.CheckRun.ID)
	exact, err := db.GetCheckRunState(ctx, 12, 44)
	require.NoError(t, err)
	require.Equal(t, exact, first[0].State)
	next, err := db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now, first[0].State.FirstObservationID, upper, 1, true)
	require.NoError(t, err)
	require.Len(t, next, 1)
	require.EqualValues(t, 45, next[0].State.Observation.Event.CheckRun.ID)
	tail, err := db.ListExternalCheckVerificationCandidates(ctx, now.Add(-time.Hour), now, next[0].State.FirstObservationID, upper, 1, true)
	require.NoError(t, err)
	require.Empty(t, tail, "the captured scan bound excludes later identities")
	// Selection only changes verifier eligibility. Contradictory webhook
	// evidence and its dashboard interpretation remain available unchanged.
	current, err := db.GetCheckRunState(ctx, 12, 41)
	require.NoError(t, err)
	require.Equal(t, uncertain, current)
	retained, err := db.ListCheckRunObservations(ctx, 12, 41, 0, 10)
	require.NoError(t, err)
	require.Len(t, retained, 2)
	after, err := db.SummarizeExternalChecks(ctx, 12, 88, true, now.Add(-time.Hour))
	require.NoError(t, err)
	require.Equal(t, summary, after)
}
