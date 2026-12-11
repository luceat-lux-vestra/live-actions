package services

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/require"
)

type reconciliationTestStore struct {
	candidate  database.RunReconciliationCandidate
	candidates []database.RunReconciliationCandidate
	completed  int
	result     string
	startedAt  time.Time
}

func (s *reconciliationTestStore) ListRunReconciliationCandidates(context.Context, time.Time, int64, int) ([]database.RunReconciliationCandidate, error) {
	if s.candidates != nil {
		return s.candidates, nil
	}
	return []database.RunReconciliationCandidate{s.candidate}, nil
}

func (s *reconciliationTestStore) CompleteReconciledRun(_ context.Context, _ database.RunReconciliationCandidate, conclusion string, _ time.Time, startedAt time.Time) (bool, error) {
	s.completed++
	s.result = conclusion
	s.startedAt = startedAt
	return true, nil
}

func TestRunReconcilerRepairsOnlyConfirmedCompletion(t *testing.T) {
	logger.InitLogger("error")
	for _, tc := range []struct {
		name string
		code int
		body string
		want int
	}{
		{"completed", 200, `{"id":41,"status":"completed","conclusion":"failure","updated_at":"2026-01-01T01:00:00Z","run_started_at":"2026-01-01T00:30:00Z"}`, 1},
		{"active", 200, `{"id":41,"status":"in_progress"}`, 0},
		{"missing", 404, "", 0},
		{"rate limited", 429, "", 0},
		{"wrong ID", 200, `{"id":42,"status":"completed","conclusion":"success","updated_at":"2026-01-01T01:00:00Z"}`, 0},
		{"malformed", 200, "{", 0},
		{"no conclusion", 200, `{"id":41,"status":"completed","updated_at":"2026-01-01T01:00:00Z"}`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &reconciliationTestStore{candidate: database.RunReconciliationCandidate{
				ID: 41, HTMLURL: "https://github.com/owner/repo/actions/runs/41",
				Status: models.JobStatusInProgress,
			}}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/repos/owner/repo/actions/runs/41" || req.Header.Get("Authorization") != "Bearer test-token" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.WriteHeader(tc.code)
				_, _ = fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			var notifications []models.WorkflowUpdateEvent
			r, err := NewRunReconciler(store, "github.com", "test-token", time.Minute, time.Hour, func(event models.WorkflowUpdateEvent) {
				notifications = append(notifications, event)
			})
			require.NoError(t, err)
			r.apiBase = srv.URL
			r.sweep(context.Background())
			require.Equal(t, tc.want, store.completed)
			require.Len(t, notifications, tc.want)
			if tc.want > 0 {
				require.Equal(t, "failure", store.result)
				require.True(t, store.startedAt.Equal(time.Date(2026, 1, 1, 0, 30, 0, 0, time.UTC)))
				require.Equal(t, store.startedAt, notifications[0].WorkflowRun.RunStartedAt)
				require.EqualValues(t, 41, notifications[0].WorkflowRun.ID)
				require.Equal(t, models.JobStatusCompleted, notifications[0].WorkflowRun.Status)
				require.Equal(t, "failure", notifications[0].WorkflowRun.Conclusion)
				require.Equal(t, store.candidate.HTMLURL, notifications[0].WorkflowRun.HtmlUrl)
			}
		})
	}
}

func TestRunReconcilerRejectsUntrustedURL(t *testing.T) {
	r, err := NewRunReconciler(nil, "github.com", "test-token", time.Minute, time.Hour, nil)
	require.NoError(t, err)
	for _, raw := range []string{
		"https://example.org/owner/repo/actions/runs/41",
		"https://github.com@evil.example/owner/repo/actions/runs/41",
		"https://github.com/owner/repo/actions/runs/42",
		"https://github.com/../repo/actions/runs/41",
		"http://github.com/owner/repo/actions/runs/41",
	} {
		_, err := r.endpoint(database.RunReconciliationCandidate{ID: 41, HTMLURL: raw})
		require.Error(t, err)
	}
}

func TestRunReconcilerOnlyBacksOffForRateLimits(t *testing.T) {
	logger.InitLogger("error")
	for _, tc := range []struct {
		name      string
		code      int
		headers   map[string]string
		body      string
		rateLimit bool
	}{
		{"permission denied", 403, nil, `{"message":"Resource not accessible by integration"}`, false},
		{"SSO required", 403, map[string]string{"X-GitHub-SSO": "required"}, `{"message":"SSO authorization required"}`, false},
		{"primary limit", 403, map[string]string{"X-RateLimit-Remaining": "0"}, "", true},
		{"secondary limit header", 403, map[string]string{"Retry-After": "120"}, "", true},
		{"secondary limit message", 403, nil, `{"message":"You have exceeded a secondary rate limit."}`, true},
		{"too many requests", 429, nil, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &reconciliationTestStore{candidates: []database.RunReconciliationCandidate{
				{ID: 41, HTMLURL: "https://github.com/owner/private/actions/runs/41"},
				{ID: 42, HTMLURL: "https://github.com/owner/public/actions/runs/42"},
			}}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/repos/owner/private/actions/runs/41" {
					for key, value := range tc.headers {
						w.Header().Set(key, value)
					}
					w.WriteHeader(tc.code)
					_, _ = fmt.Fprint(w, tc.body)
					return
				}
				_, _ = fmt.Fprint(w, `{"id":42,"status":"completed","conclusion":"success","updated_at":"2026-01-01T01:00:00Z"}`)
			}))
			defer srv.Close()
			r, err := NewRunReconciler(store, "github.com", "test-token", time.Minute, time.Hour, nil)
			require.NoError(t, err)
			r.apiBase = srv.URL
			r.sweep(context.Background())
			if tc.rateLimit {
				require.Zero(t, store.completed)
				require.True(t, r.retryAt.After(time.Now()))
				require.EqualValues(t, 41, r.cursor)
				if tc.headers["Retry-After"] == "120" {
					require.True(t, time.Until(r.retryAt) > time.Minute)
				}
			} else {
				require.Equal(t, 1, store.completed)
				require.Equal(t, "success", store.result)
				require.True(t, r.retryAt.IsZero())
			}
		})
	}
}

func TestRunReconcilerNormalizesHTTPSHost(t *testing.T) {
	for _, tc := range []struct {
		name    string
		host    string
		runHost string
		apiBase string
	}{
		{"public default port", "github.com:443", "github.com", "https://api.github.com"},
		{"public URL default port", "github.com", "github.com:443", "https://api.github.com"},
		{"public uppercase", "GITHUB.COM:443", "github.com:443", "https://api.github.com"},
		{"enterprise cloud", "tenant.ghe.com:443", "tenant.ghe.com", "https://api.tenant.ghe.com"},
		{"enterprise server default", "git.example.org:443", "git.example.org", "https://git.example.org/api/v3"},
		{"enterprise server custom", "git.example.org:8443", "git.example.org:8443", "https://git.example.org:8443/api/v3"},
		{"enterprise server port mismatch", "git.example.org:8443", "git.example.org", ""},
		{"public port mismatch", "github.com", "github.com:8443", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewRunReconciler(nil, tc.host, "test-token", time.Minute, time.Hour, nil)
			require.NoError(t, err)
			endpoint, err := r.endpoint(database.RunReconciliationCandidate{
				ID: 41, HTMLURL: "https://" + tc.runHost + "/owner/repo/actions/runs/41",
			})
			if tc.apiBase == "" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.apiBase+"/repos/owner/repo/actions/runs/41", endpoint)
		})
	}
}
