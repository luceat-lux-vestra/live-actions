package services

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestJobReconcilerValidatesAuthoritativeResponse(t *testing.T) {
	logger.InitLogger("error")
	candidate := database.JobReconciliationCandidate{
		ID: 1, RunID: 10, RunAttempt: 1, Status: models.JobStatusStale,
		HTMLURL: "https://github.com/owner/repo/actions/runs/10/job/1",
	}
	completed := `{"id":1,"run_id":10,"run_attempt":1,"status":"completed","conclusion":"success","started_at":"2026-01-01T00:00:00Z","completed_at":"2026-01-01T00:01:00Z"}`
	for _, tc := range []struct {
		name string
		code int
		body string
		want bool
	}{
		{"completed", 200, completed, true},
		{"active", 200, `{"id":1,"run_id":10,"run_attempt":1,"status":"in_progress"}`, false},
		{"wrong job", 200, strings.Replace(completed, "\"id\":1", "\"id\":2", 1), false},
		{"wrong parent", 200, strings.Replace(completed, "run_id\":10", "run_id\":11", 1), false},
		{"wrong attempt", 200, strings.Replace(completed, "run_attempt\":1", "run_attempt\":2", 1), false},
		{"missing attempt", 200, strings.Replace(completed, "\"run_attempt\":1,", "", 1), true},
		{"negative attempt", 200, strings.Replace(completed, "run_attempt\":1", "run_attempt\":-1", 1), false},
		{"missing conclusion", 200, strings.Replace(completed, "success", "", 1), false},
		{"trailing JSON", 200, completed + " {}", false},
		{"too large", 200, completed + strings.Repeat(" ", maxReconciliationResponseBytes), false},
		{"not found", 404, "", false},
		{"rate limit", 429, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := new(database.MockDatabase)
			var events []models.WorkflowUpdateEvent
			if tc.want {
				db.On("CompleteReconciledJob", mock.Anything, candidate, mock.MatchedBy(func(job models.WorkflowJob) bool {
					return job.ID == 1 && job.RunID == 10 && job.RunAttempt == 1 &&
						job.Conclusion == "success" && !job.CompletedAt.IsZero()
				})).Return(true, nil).Once()
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/repos/owner/repo/actions/jobs/1" || req.Header.Get("Authorization") != "Bearer test-token" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.WriteHeader(tc.code)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			r, err := NewRunReconciler(db, "github.com", "test-token", time.Minute, time.Hour, func(event models.WorkflowUpdateEvent) {
				events = append(events, event)
			})
			require.NoError(t, err)
			r.apiBase = srv.URL
			_ = r.reconcileJob(context.Background(), candidate)
			db.AssertExpectations(t)
			if tc.want {
				require.Len(t, events, 1)
				require.Equal(t, "job", events[0].Type)
				require.EqualValues(t, 1, events[0].ID)
			} else {
				require.Empty(t, events)
			}
			if tc.code == 429 {
				require.True(t, r.retryAt.After(time.Now()))
			}
		})
	}
}

func TestJobReconcilerRejectsUntrustedURLs(t *testing.T) {
	r, err := NewRunReconciler(nil, "github.com", "test-token", time.Minute, time.Hour, nil)
	require.NoError(t, err)
	for _, raw := range []string{
		"https://evil.example/owner/repo/actions/runs/10/job/1",
		"https://github.com/owner/repo/actions/runs/11/job/1",
		"https://github.com/owner/repo/actions/runs/10/job/2",
		"https://github.com/../repo/actions/runs/10/job/1",
		"http://github.com/owner/repo/actions/runs/10/job/1",
		"https://evil.example/owner/repo/runs/1?check_suite_focus=true",
		"http://github.com/owner/repo/runs/1?check_suite_focus=true",
		"https://user@github.com/owner/repo/runs/1?check_suite_focus=true",
		"https://github.com/../repo/runs/1?check_suite_focus=true",
		"https://github.com/owner/repo/runs/not-a-number?check_suite_focus=true",
		"https://github.com/owner/repo/runs/0?check_suite_focus=true",
		"https://github.com/owner/repo/runs/-1?check_suite_focus=true",
		"https://github.com/owner/repo/runs/01?check_suite_focus=true",
		"https://github.com/owner/repo/runs/9223372036854775808?check_suite_focus=true",
		"https://github.com/owner/repo/actions/runs/1?check_suite_focus=true",
	} {
		_, err := r.jobEndpoint(database.JobReconciliationCandidate{ID: 1, RunID: 10, HTMLURL: raw})
		require.Error(t, err)
	}
}

func TestJobSweepPreservesCursorOnSharedRateLimit(t *testing.T) {
	logger.InitLogger("error")
	db := new(database.MockDatabase)
	c := database.JobReconciliationCandidate{
		ID: 1, RunID: 10, RunAttempt: 1,
		HTMLURL: "https://github.com/owner/repo/actions/runs/10/job/1",
	}
	db.On("JobReconciliationUpperID", mock.Anything).Return(int64(1), nil).Once()
	db.On("ListJobReconciliationCandidates", mock.Anything, mock.Anything, int64(0), int64(1), reconciliationBatchSize).
		Return([]database.JobReconciliationCandidate{c}, nil).Twice()
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if requests.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = fmt.Fprint(w, `{"id":1,"run_id":10,"run_attempt":1,"status":"in_progress"}`)
	}))
	defer srv.Close()
	r, err := NewRunReconciler(db, "github.com", "test-token", time.Minute, time.Hour, nil)
	require.NoError(t, err)
	r.apiBase = srv.URL
	ctx := context.Background()
	r.sweepJobs(ctx)
	require.Zero(t, r.jobCursor)
	require.EqualValues(t, 1, r.jobUpperID)
	require.True(t, r.retryAt.After(time.Now()))
	// Both scans must honor the same backoff. No mock DB reads expected.
	r.sweepAll(ctx)
	r.retryAt = time.Now().Add(-time.Second)
	r.sweepJobs(ctx)
	require.Zero(t, r.jobCursor)
	require.Zero(t, r.jobUpperID)
	db.AssertExpectations(t)
}

func TestJobReconcilerSupportsLegacyLinksAndMissingLinkFallback(t *testing.T) {
	r, err := NewRunReconciler(nil, "github.com", "test-token", time.Minute, time.Hour, nil)
	require.NoError(t, err)
	for _, raw := range []string{
		"https://github.com/owner/repo/actions/runs/10/job/1",
		"https://github.com/owner/repo/actions/runs/10/jobs/99",
		"https://github.com/owner/repo/runs/10/jobs/99",
		"https://github.com/owner/repo/runs/1?check_suite_focus=true",
		"https://github.com/owner/repo/runs/99?check_suite_focus=true",
		"",
	} {
		endpoint, err := r.jobEndpoint(database.JobReconciliationCandidate{
			ID: 1, RunID: 10, HTMLURL: raw,
			ParentURL: "https://github.com/owner/repo/actions/runs/10",
		})
		require.NoError(t, err)
		require.Equal(t, "https://api.github.com/repos/owner/repo/actions/jobs/1", endpoint)
	}
	for _, parent := range []string{
		"https://evil.example/owner/repo/actions/runs/10",
		"https://github.com/owner/repo/actions/runs/11",
		"",
	} {
		_, err := r.jobEndpoint(database.JobReconciliationCandidate{ID: 1, RunID: 10, ParentURL: parent})
		require.Error(t, err)
	}
	// A present but untrusted URL must not be silently replaced.
	_, err = r.jobEndpoint(database.JobReconciliationCandidate{
		ID: 1, RunID: 10, HTMLURL: "https://evil.example/owner/repo/runs/10/jobs/99",
		ParentURL: "https://github.com/owner/repo/actions/runs/10",
	})
	require.Error(t, err)
}

func TestJobReconcilerShortLegacyLinkValidatesStoredIdentity(t *testing.T) {
	logger.InitLogger("error")
	candidate := database.JobReconciliationCandidate{
		ID: 6653410527, RunID: 2408553341, RunAttempt: 1, Status: models.JobStatusStale,
		HTMLURL: "https://github.com/gsmet/quarkus-bot-java-playground/runs/6653410527?check_suite_focus=true",
	}
	for _, tc := range []struct {
		name  string
		id    int64
		runID int64
		want  bool
	}{
		{"matching", candidate.ID, candidate.RunID, true},
		{"wrong job", candidate.ID + 1, candidate.RunID, false},
		{"wrong run", candidate.ID, candidate.RunID + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := new(database.MockDatabase)
			if tc.want {
				db.On("CompleteReconciledJob", mock.Anything, candidate, mock.MatchedBy(func(job models.WorkflowJob) bool {
					return job.ID == candidate.ID && job.RunID == candidate.RunID && job.RunAttempt == candidate.RunAttempt
				})).Return(true, nil).Once()
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/repos/gsmet/quarkus-bot-java-playground/actions/jobs/6653410527" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				_, _ = fmt.Fprintf(w, `{"id":%d,"run_id":%d,"run_attempt":1,"status":"completed","conclusion":"success","completed_at":"2026-01-01T00:01:00Z"}`, tc.id, tc.runID)
			}))
			defer srv.Close()
			r, err := NewRunReconciler(db, "github.com", "test-token", time.Minute, time.Hour, nil)
			require.NoError(t, err)
			r.apiBase = srv.URL
			err = r.reconcileJob(context.Background(), candidate)
			if tc.want {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "GitHub response job identity mismatch")
			}
			db.AssertExpectations(t)
		})
	}
}

func TestJobReconciler404CooldownDoesNotBlockOtherJobs(t *testing.T) {
	logger.InitLogger("error")
	db := new(database.MockDatabase)
	c := database.JobReconciliationCandidate{
		ID: 1, RunID: 10, RunAttempt: 1,
		HTMLURL: "https://github.com/owner/repo/actions/runs/10/job/1",
	}
	other := c
	other.ID = 2
	other.HTMLURL = "https://github.com/owner/repo/actions/runs/10/job/2"
	db.On("JobReconciliationUpperID", mock.Anything).Return(int64(2), nil).Twice()
	db.On("ListJobReconciliationCandidates", mock.Anything, mock.Anything, int64(0), int64(2), reconciliationBatchSize).
		Return([]database.JobReconciliationCandidate{c, other}, nil).Twice()
	var missingRequests, otherRequests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/repos/owner/repo/actions/jobs/1":
			missingRequests.Add(1)
			w.WriteHeader(http.StatusNotFound)
		case "/repos/owner/repo/actions/jobs/2":
			otherRequests.Add(1)
			_, _ = fmt.Fprint(w, `{"id":2,"run_id":10,"run_attempt":1,"status":"in_progress"}`)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()
	r, err := NewRunReconciler(db, "github.com", "test-token", time.Minute, time.Hour, nil)
	require.NoError(t, err)
	r.apiBase = srv.URL
	ctx := context.Background()
	r.sweepJobs(ctx)
	r.sweepJobs(ctx)
	require.EqualValues(t, 1, missingRequests.Load())
	require.EqualValues(t, 2, otherRequests.Load())
	require.Zero(t, r.retryAt)
	require.Zero(t, r.jobCursor)

	// A changed snapshot retries immediately.
	c.UpdatedRaw = "changed"
	require.Error(t, r.reconcileJob(ctx, c))
	require.EqualValues(t, 2, missingRequests.Load())

	// An expired negative entry also retries.
	entry := r.jobMissing[c.ID]
	entry.until = time.Now().Add(-time.Second)
	r.jobMissing[c.ID] = entry
	require.Error(t, r.reconcileJob(ctx, c))
	require.EqualValues(t, 3, missingRequests.Load())
	db.AssertExpectations(t)
}

func TestJobReconcilerMissingCacheBound(t *testing.T) {
	r, err := NewRunReconciler(nil, "github.com", "test-token", time.Minute, time.Hour, nil)
	require.NoError(t, err)
	now := time.Now()
	for i := int64(1); i <= maxMissingJobCache+1; i++ {
		r.rememberMissingJob(database.JobReconciliationCandidate{ID: i}, now.Add(time.Duration(i)*time.Second))
	}
	require.Len(t, r.jobMissing, maxMissingJobCache)
	require.False(t, r.skipMissingJob(database.JobReconciliationCandidate{ID: 1}, now))
	require.True(t, r.skipMissingJob(database.JobReconciliationCandidate{ID: maxMissingJobCache + 1}, now))
}
