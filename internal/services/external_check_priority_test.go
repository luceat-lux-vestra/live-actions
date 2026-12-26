package services

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
)

func TestExternalPriorityChecksFreshArrivalBeyondFrozenHistoricalBound(t *testing.T) {
	logger.InitLogger("error")
	w, read, err := database.InitDB(filepath.Join(t.TempDir(), "priority.db"))
	require.NoError(t, err)
	db := database.NewDBWrapper(w, read)
	t.Cleanup(func() { db.StopExternalQueries(); _ = read.Close(); _ = w.Close() })
	ctx := context.Background()
	old := time.Now().UTC().Add(-25 * time.Hour)
	seed := func(id int64, at time.Time) {
		event := externalCheckStateFixture().Observation.Event
		event.CheckRun.Name = "check"
		event.CheckRun.ID = id
		event.CheckRun.HeadSHA = fmt.Sprintf("%040x", id)
		event.CheckRun.StartedAt = &at
		inserted, err := db.StoreCheckRunObservation(ctx, event, fmt.Sprintf("seed-%d", id), at)
		require.NoError(t, err)
		require.True(t, inserted)
	}
	for id := int64(1); id <= 20; id++ {
		seed(id, old)
	}
	oldUpper, err := db.ExternalCheckVerificationUpperID(ctx)
	require.NoError(t, err)
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	require.NoError(t, r.EnableExternalCheckVerification(db))
	r.external.upperID = oldUpper // Simulate ongoing historical scan.
	seed(21, time.Now().UTC().Add(-time.Second))
	var requested []int64
	dispatch := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		dispatch++
		require.Equal(t, http.MethodGet, req.Method)
		require.Equal(t, "api.github.com", req.URL.Host)
		body := ""
		switch {
		case req.URL.Path == "/repos/owner/repo":
			body = `{"id":9,"full_name":"owner/repo"}`
		case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"):
			id, err := strconv.ParseInt(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"), 10, 64)
			require.NoError(t, err)
			requested = append(requested, id)
			if id <= 10 {
				body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":12},"head_sha":"%040x","status":"completed","conclusion":"success","completed_at":"%s"}`, id, id, id, old.Add(time.Minute).Format(time.RFC3339Nano))
			} else {
				body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"app":{"id":12},"head_sha":"%040x","status":"in_progress"}`, id, id, id)
			}
		case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/commits/"):
			sha := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/commits/"), "/pulls")
			state := "closed"
			if sha == fmt.Sprintf("%040x", 21) || sha == fmt.Sprintf("%040x", 22) {
				state = "open"
			}
			body = fmt.Sprintf(`[{"number":1,"state":"%s","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, state, sha)
		case req.URL.Path == "/repos/owner/repo/pulls":
			body = "[]"
		default:
			t.Fatalf("unexpected path %s", req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	r.sweepExternalChecks(ctx)
	require.LessOrEqual(t, dispatch, externalCheckRequestBudget)
	require.NotEmpty(t, requested)
	require.Equal(t, int64(21), requested[0], "new check beyond old scan bound must be visited first")
	current, err := db.GetExternalCheckVerification(ctx, 9, 21)
	require.NoError(t, err)
	require.Equal(t, "current_open_head", current.PRScope)
	require.Equal(t, "in_progress", current.Status)
	require.Positive(t, r.external.cursor, "historical lane must also advance")
	firstCursor := r.external.cursor
	oldVerified, err := db.GetExternalCheckVerification(ctx, 9, 1)
	require.NoError(t, err)
	require.Equal(t, "completed", oldVerified.Status)
	// Another new check arrives while the historical bound remains frozen.
	seed(22, time.Now().UTC().Add(-time.Second))
	requested = nil
	dispatch = 0
	r.sweepExternalChecks(ctx)
	require.LessOrEqual(t, dispatch, externalCheckRequestBudget)
	require.NotEmpty(t, requested)
	require.Equal(t, int64(22), requested[0])
	_, err = db.GetExternalCheckVerification(ctx, 9, 22)
	require.NoError(t, err)
	require.Greater(t, r.external.cursor, firstCursor)
}

// The same identity can require >10 transport dispatches because each
// permitted same-origin redirect counts. It must not pin a scan forever.
func TestExternalBudgetExhaustionDefersCostlyIdentityAndAdvances(t *testing.T) {
	logger.InitLogger("error")
	r, err := NewRunReconciler(nil, "github.com", "mock-only", time.Minute, time.Hour, nil)
	require.NoError(t, err)
	store := &externalCheckTestStore{candidates: externalCheckCandidateFixtures(2)}
	require.NoError(t, r.EnableExternalCheckVerification(store))
	calls := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		h := make(http.Header)
		step, _ := strconv.Atoi(req.URL.Query().Get("mock_step"))
		// First identity consumes the entire slice in a valid redirect chain.
		// The subsequent identity is not redirected, so it can demonstrate
		// actual progress once the costly predecessor has been deferred.
		if r.external.cursor == 0 && step < 3 {
			u := *req.URL
			q := u.Query()
			q.Set("mock_step", strconv.Itoa(step+1))
			u.RawQuery = q.Encode()
			h.Set("Location", u.String())
			return &http.Response{StatusCode: 302, Header: h, Body: io.NopCloser(strings.NewReader(""))}, nil
		}
		body := ""
		switch {
		case req.URL.Path == "/repos/owner/repo":
			body = `{"id":9,"full_name":"owner/repo"}`
		case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"):
			id, _ := strconv.ParseInt(strings.TrimPrefix(req.URL.Path, "/repos/owner/repo/check-runs/"), 10, 64)
			body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/%d","id":%d,"head_sha":"%s","app":{"id":12},"status":"in_progress"}`, id, id, externalCheckTestHead)
		case strings.HasPrefix(req.URL.Path, "/repos/owner/repo/commits/"):
			body = fmt.Sprintf(`[{"number":1,"state":"open","base":{"repo":{"id":9}},"head":{"sha":"%s"}}]`, externalCheckTestHead)
		default:
			t.Fatalf("unexpected path %s", req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	r.sweepExternalChecks(context.Background())
	require.Equal(t, externalCheckRequestBudget, calls)
	require.Empty(t, store.verified)
	require.Equal(t, store.candidates[0].State.FirstObservationID, r.external.cursor)
	require.True(t, r.external.failedUntil[store.candidates[0].Revision].After(time.Now()))
	firstCalls := calls
	r.sweepExternalChecks(context.Background())
	require.LessOrEqual(t, calls-firstCalls, externalCheckRequestBudget)
	require.Len(t, store.verified, 1)
	require.Equal(t, int64(42), store.verified[0].CheckRunID)
	require.Equal(t, "current_open_head", store.verified[0].PRScope)
}

func TestExternalPriorityBudgetExhaustionPreservesHistoricalReserve(t *testing.T) {
	logger.InitLogger("error")
	w, read, err := database.InitDB(filepath.Join(t.TempDir(), "priority-exhaust.db"))
	require.NoError(t, err)
	db := database.NewDBWrapper(w, read)
	t.Cleanup(func() { db.StopExternalQueries(); _ = read.Close(); _ = w.Close() })
	ctx := context.Background()
	old := time.Now().UTC().Add(-2 * time.Hour)
	for _, id := range []int64{1, 2} {
		at := old
		if id == 2 {
			at = time.Now().UTC().Add(-time.Second)
		}
		event := externalCheckStateFixture().Observation.Event
		event.CheckRun.ID = id
		event.CheckRun.Name = "review"
		event.CheckRun.StartedAt = &at
		_, err := db.StoreCheckRunObservation(ctx, event, fmt.Sprintf("seed-%d", id), at)
		require.NoError(t, err)
	}
	r, err := NewRunReconciler(nil, "github.com", "mock-only", 15*time.Minute, time.Hour, nil)
	require.NoError(t, err)
	require.NoError(t, r.EnableExternalCheckVerification(db))
	calls := 0
	r.client.Transport = externalCheckMockTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		h := make(http.Header)
		step, _ := strconv.Atoi(req.URL.Query().Get("mock_step"))
		if calls <= externalCheckPriorityBudget && step < 3 {
			u := *req.URL
			q := u.Query()
			q.Set("mock_step", strconv.Itoa(step+1))
			u.RawQuery = q.Encode()
			h.Set("Location", u.String())
			return &http.Response{StatusCode: 302, Header: h, Body: io.NopCloser(strings.NewReader(""))}, nil
		}
		var body string
		switch req.URL.Path {
		case "/repos/owner/repo":
			body = `{"id":9,"full_name":"owner/repo"}`
		case "/repos/owner/repo/check-runs/1":
			body = fmt.Sprintf(`{"url":"https://api.github.com/repos/owner/repo/check-runs/1","id":1,"app":{"id":12},"head_sha":"%s","status":"completed","conclusion":"success","completed_at":"%s"}`, externalCheckTestHead, old.Add(time.Minute).Format(time.RFC3339Nano))
		default:
			t.Fatalf("unexpected request %s", req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	r.sweepExternalChecks(ctx)
	require.Equal(t, externalCheckPriorityBudget+2, calls, "priority cap consumed exactly five, historical had room")
	verified, err := db.GetExternalCheckVerification(ctx, 9, 1)
	require.NoError(t, err)
	require.Equal(t, "completed", verified.Status)
	_, err = db.GetExternalCheckVerification(ctx, 9, 2)
	require.Error(t, err, "partial priority lookup must not synthesize evidence")
}
