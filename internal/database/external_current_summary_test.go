package database

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/require"
)

func TestExternalCurrentPartitionReconcilesWithoutRewritingObservations(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	fresh := now.Add(-5 * time.Minute)
	old := now.Add(-25 * time.Hour)
	for id := int64(1); id <= 21; id++ {
		event := verificationFixture(id)
		at := fresh
		if id >= 8 && id <= 12 {
			event.CheckRun.Status = "queued"
			event.CheckRun.StartedAt = nil
		} else {
			if id >= 13 && id <= 20 {
				at = old
			}
			event.CheckRun.StartedAt = &at
		}
		_, err := db.StoreCheckRunObservation(ctx, event, fmt.Sprintf("initial-%d", id), at)
		require.NoError(t, err)
	}
	cutoff := now.Add(-24 * time.Hour)
	history, err := db.SummarizeExternalChecks(ctx, 12, 88, true, cutoff)
	require.NoError(t, err)
	require.Equal(t, int64(8), history.Running)
	require.Equal(t, int64(5), history.Pending)
	require.Equal(t, int64(8), history.Stale)
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	candidates, err := db.ListExternalCheckVerificationCandidates(ctx, now, now.Add(-time.Hour), 0, upper, 100, true)
	require.NoError(t, err)
	require.Len(t, candidates, 21)
	for _, c := range candidates {
		v := resultForCandidate(c, now)
		id := v.CheckRunID
		if id == 6 || id == 7 || id >= 13 {
			v.Status, v.Conclusion, v.CompletedAt = "in_progress", "", nil
			v.PRListComplete = true
			switch id {
			case 20:
				v.PRScope = "unassociated"
			case 21:
				v.PRScope = "current_open_head"
				v.PullRequests = []models.ExternalCheckPullRequest{{Number: 1, RepositoryID: 12, State: "open", HeadSHA: v.HeadSHA}}
			default:
				v.PRScope = "obsolete"
				v.PullRequests = []models.ExternalCheckPullRequest{{Number: id, RepositoryID: 12, State: "closed", HeadSHA: v.HeadSHA, MergeStateKnown: true}}
			}
		}
		wrote, err := db.StoreExternalCheckVerification(ctx, c, v)
		require.NoError(t, err)
		require.True(t, wrote)
	}
	summary, err := db.queryExternalCheckSummary(ctx, 12, 88, true, cutoff, now, 30*time.Minute)
	require.NoError(t, err)
	require.NotNil(t, summary.Current)
	require.Equal(t, int64(1), summary.Current.Running)
	require.Equal(t, int64(0), summary.Current.Pending)
	require.Equal(t, int64(10), summary.Current.APICompleted)
	require.Equal(t, int64(9), summary.Current.Obsolete)
	require.Equal(t, int64(0), summary.Current.Unverified)
	require.Equal(t, int64(1), summary.Current.RunningScopeUnproven)
	require.Equal(t, "api_completed", summary.Active[0].CurrentCategory)
	summary.Current = nil
	for i := range summary.Active {
		summary.Active[i].CurrentCategory = ""
		summary.Active[i].CurrentVerifiedAt = nil
	}
	require.Equal(t, history, summary, "history must not be changed by API snapshots")

	// Same-millisecond additional webhook invalidates the matching API revision.
	event := verificationFixture(21)
	event.CheckRun.StartedAt = &fresh
	_, err = db.StoreCheckRunObservation(ctx, event, "second-21", fresh)
	require.NoError(t, err)
	summary, err = db.queryExternalCheckSummary(ctx, 12, 88, true, cutoff, now, 30*time.Minute)
	require.NoError(t, err)
	require.Equal(t, int64(0), summary.Current.Running)
	require.Equal(t, int64(1), summary.Current.Unverified)
	require.Equal(t, int64(1), summary.Current.RunningScopeUnproven)
	stale, err := db.queryExternalCheckSummary(ctx, 12, 88, true, cutoff, now.Add(31*time.Minute), 30*time.Minute)
	require.NoError(t, err)
	require.Equal(t, int64(1), stale.Current.Unverified)
	require.Equal(t, int64(1), stale.Current.LastNonterminal)
	require.Equal(t, int64(10), stale.Current.LastTerminal)
	require.Equal(t, int64(9), stale.Current.LastObsolete)
	require.Equal(t, int64(0), stale.Current.APICompleted)
	require.Equal(t, int64(0), stale.Current.Obsolete)
}

func TestVerifiedPendingNeverCountsAsRunningAndInvalidatesCache(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	event := verificationFixture(55)
	event.CheckRun.Status = "queued"
	event.CheckRun.StartedAt = nil
	_, err := db.StoreCheckRunObservation(ctx, event, "queued-55", now.Add(-time.Minute))
	require.NoError(t, err)
	load := func() ExternalCheckSummary {
		s, err := db.CachedExternalCheckSummaryWithVerification(ctx, 12, 88, true, 24*time.Hour, 30*time.Minute)
		require.NoError(t, err)
		require.NotNil(t, s.Current)
		return s
	}
	require.Equal(t, int64(1), load().Current.Unverified)
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	cs, err := db.ListExternalCheckVerificationCandidates(ctx, now, now.Add(-time.Minute), 0, upper, 10, true)
	require.NoError(t, err)
	require.Len(t, cs, 1)
	v := resultForCandidate(cs[0], now)
	v.Status, v.Conclusion, v.CompletedAt = "queued", "", nil
	v.PRScope, v.PRListComplete = "current_open_head", true
	v.PullRequests = []models.ExternalCheckPullRequest{{Number: 55, RepositoryID: 12, State: "open", HeadSHA: v.HeadSHA}}
	wrote, err := db.StoreExternalCheckVerification(ctx, cs[0], v)
	require.NoError(t, err)
	require.True(t, wrote)
	s := load()
	require.Equal(t, int64(1), s.Current.Pending)
	require.Equal(t, int64(0), s.Current.Running)
	require.Equal(t, int64(0), s.Current.Unverified)
	s.Current.Pending = 999
	require.Equal(t, int64(1), load().Current.Pending, "cached value must not alias caller")
}

func TestExternalScheduledCandidateCadenceAndPriority(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	old := now.Add(-2 * time.Hour)
	for id := int64(1); id <= 5; id++ {
		event := verificationFixture(id)
		at := old
		if id == 4 {
			at = now.Add(-time.Minute)
		}
		event.CheckRun.StartedAt = &at
		_, err := db.StoreCheckRunObservation(ctx, event, fmt.Sprintf("cadence-%d", id), at)
		require.NoError(t, err)
	}
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	candidates, err := db.ListExternalCheckVerificationCandidates(ctx, now, now, 0, upper, 10, true)
	require.NoError(t, err)
	require.Len(t, candidates, 5)
	for _, c := range candidates[:3] {
		v := resultForCandidate(c, now.Add(-40*time.Minute))
		if v.CheckRunID != 1 {
			v.Status, v.Conclusion, v.CompletedAt = "in_progress", "", nil
			v.PRListComplete = true
			v.PRScope = "obsolete"
			p := models.ExternalCheckPullRequest{Number: v.CheckRunID, RepositoryID: 12, HeadSHA: v.HeadSHA, State: "closed", MergeStateKnown: true}
			if v.CheckRunID == 3 {
				v.PRScope = "current_open_head"
				p.State = "open"
				v.VerifiedAt = now.Add(-20 * time.Minute)
			}
			v.PullRequests = []models.ExternalCheckPullRequest{p}
		}
		ok, err := db.StoreExternalCheckVerification(ctx, c, v)
		require.NoError(t, err)
		require.True(t, ok)
	}
	policy := ExternalCheckVerificationSchedule{TerminalBefore: now.Add(-24 * time.Hour), ObsoleteBefore: now.Add(-time.Hour)}
	ids := func(cs []ExternalCheckVerificationCandidate) []int64 {
		v := make([]int64, 0, len(cs))
		for _, c := range cs {
			v = append(v, c.State.Observation.Event.CheckRun.ID)
		}
		return v
	}
	get := func(p ExternalCheckVerificationSchedule) []int64 {
		cs, err := db.ListExternalCheckScheduledCandidates(ctx, now, now.Add(-15*time.Minute), 0, upper, 10, true, p)
		require.NoError(t, err)
		return ids(cs)
	}
	require.Equal(t, []int64{3, 4, 5}, get(policy))
	policy.PrioritySince = now.Add(-30 * time.Minute)
	policy.PreferActive = true
	require.Equal(t, []int64{3, 4}, get(policy))
	policy.PreferActive = false
	require.Equal(t, []int64{4, 3}, get(policy))
}

func TestLegacyObsoleteWithoutMergePresenceIsUnverifiedOnRead(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	_, err := db.StoreCheckRunObservation(ctx, verificationFixture(101), "old-check", now.Add(-time.Hour))
	require.NoError(t, err)
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	cs, err := db.ListExternalCheckVerificationCandidates(ctx, now, now, 0, upper, 10, true)
	require.NoError(t, err)
	require.Len(t, cs, 1)
	v := resultForCandidate(cs[0], now)
	v.Status, v.Conclusion, v.CompletedAt = "in_progress", "", nil
	v.PRScope, v.PRListComplete = "obsolete", true
	v.PullRequests = []models.ExternalCheckPullRequest{{Number: 1, RepositoryID: 12, State: "closed", HeadSHA: v.HeadSHA, MergeStateKnown: true}}
	wrote, err := db.StoreExternalCheckVerification(ctx, cs[0], v)
	require.NoError(t, err)
	require.True(t, wrote)
	read, err := db.GetExternalCheckVerification(ctx, 12, 101)
	require.NoError(t, err)
	require.Equal(t, "obsolete", read.PRScope)
	summary, err := db.queryExternalCheckSummary(ctx, 12, 88, true, now.Add(-24*time.Hour), now, 30*time.Minute)
	require.NoError(t, err)
	require.EqualValues(t, 1, summary.Current.Obsolete)

	// Simulate an immutable older snapshot from before merge-state presence
	// was tracked. The new store rejects its unsupported obsolete claim.
	v.PullRequests[0].MergeStateKnown = false
	_, err = db.StoreExternalCheckVerification(ctx, cs[0], v)
	require.Error(t, err)
	legacy, err := json.Marshal(v)
	require.NoError(t, err)
	_, err = db.writeDB.Exec("UPDATE external_check_verifications SET snapshot=? WHERE repository_id=12 AND check_run_id=101", string(legacy))
	require.NoError(t, err)
	read, err = db.GetExternalCheckVerification(ctx, 12, 101)
	require.NoError(t, err)
	require.Equal(t, "unknown", read.PRScope)
	require.False(t, read.PullRequests[0].MergeStateKnown)
	for _, asOf := range []time.Time{now, now.Add(31 * time.Minute)} {
		summary, err = db.queryExternalCheckSummary(ctx, 12, 88, true, asOf.Add(-24*time.Hour), asOf, 30*time.Minute)
		require.NoError(t, err)
		require.EqualValues(t, 1, summary.Current.Unverified)
		require.Zero(t, summary.Current.Obsolete)
		require.Zero(t, summary.Current.LastObsolete)
	}
	var unchanged string
	require.NoError(t, db.readDB.QueryRow("SELECT snapshot FROM external_check_verifications WHERE repository_id=12 AND check_run_id=101").Scan(&unchanged))
	require.Equal(t, string(legacy), unchanged)
}

func TestExternalPriorityBoundedShortlistKeepsFreshRepositoriesAndHistoricalCoverage(t *testing.T) {
	db := newTestDB(t).(*DBWrapper)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	const backlog = 240
	for id := int64(1); id <= backlog+3; id++ {
		event := verificationFixture(id)
		at := now.Add(-2 * time.Minute)
		if id > backlog {
			event.Repository.ID = 100 + id - backlog
			event.Repository.FullName = fmt.Sprintf("fixture/repo%d", event.Repository.ID)
			at = now.Add(-time.Second)
		}
		event.CheckRun.StartedAt = &at
		_, err := db.StoreCheckRunObservation(ctx, event, fmt.Sprintf("shortlist-%d", id), at)
		require.NoError(t, err)
	}
	upper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	policy := ExternalCheckVerificationSchedule{TerminalBefore: now.Add(-24 * time.Hour), ObsoleteBefore: now.Add(-time.Hour), PrioritySince: now.Add(-time.Hour), SkipTerminalRefresh: true}
	priority, err := db.ListExternalCheckScheduledCandidates(ctx, now, now.Add(-15*time.Minute), 0, upper, 10, true, policy)
	require.NoError(t, err)
	require.Len(t, priority, 10)
	repos := map[int64]bool{}
	for _, c := range priority[:4] {
		repos[c.State.Observation.Event.Repository.ID] = true
	}
	require.Len(t, repos, 4, "fresh repositories in the bounded shortlist are visited before repeats")
	policy.PrioritySince = time.Time{}
	seen := map[int64]bool{}
	cursor := int64(0)
	for {
		page, err := db.ListExternalCheckScheduledCandidates(ctx, now, now.Add(-15*time.Minute), cursor, upper, 100, true, policy)
		require.NoError(t, err)
		if len(page) == 0 {
			break
		}
		for _, c := range page {
			require.Greater(t, c.State.FirstObservationID, cursor)
			cursor = c.State.FirstObservationID
			require.False(t, seen[c.Revision])
			seen[c.Revision] = true
		}
	}
	require.Len(t, seen, backlog+3, "independent historical scan covers identities outside the ranked shortlist")
}
