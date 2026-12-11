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
	candidate database.RunReconciliationCandidate
	completed int
	result    string
}

func (s *reconciliationTestStore) ListRunReconciliationCandidates(context.Context, time.Time, int64, int) ([]database.RunReconciliationCandidate, error) {
	return []database.RunReconciliationCandidate{s.candidate}, nil
}

func (s *reconciliationTestStore) CompleteReconciledRun(_ context.Context, _ database.RunReconciliationCandidate, conclusion string, _ time.Time) (bool, error) {
	s.completed++
	s.result = conclusion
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
		{"completed", 200, `{"id":41,"status":"completed","conclusion":"failure","updated_at":"2026-01-01T01:00:00Z"}`, 1},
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
			notifications := 0
			r, err := NewRunReconciler(store, "github.com", "test-token", time.Minute, time.Hour, func(models.WorkflowUpdateEvent) {
				notifications++
			})
			require.NoError(t, err)
			r.apiBase = srv.URL
			r.sweep(context.Background())
			require.Equal(t, tc.want, store.completed)
			require.Equal(t, tc.want, notifications)
			if tc.want > 0 {
				require.Equal(t, "failure", store.result)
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
