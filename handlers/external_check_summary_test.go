package handlers

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestExternalCheckSummaryAPI(t *testing.T) {
	router, db, cfg := setupAPITest()
	cfg.Vars.GitHubHost = "github.com"
	router.GET("/api/external-checks/summary", NewAPIHandler(cfg, db).GetExternalCheckSummary())
	db.On("CachedExternalCheckSummary", mock.Anything, int64(12), int64(88), true, mock.Anything).
		Return(database.ExternalCheckSummary{Running: 4}, nil).Once()
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/external-checks/summary?repository_id=12&app_id=88", nil))
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `{"running":4,"pending":0,"stale":0,"unknown":0,"completed":0,"active":null}`, w.Body.String())
	for _, query := range []string{"repository_id=-1", "app_id=-2", "include_native=bad"} {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/external-checks/summary?"+query, nil))
		require.Equal(t, http.StatusBadRequest, w.Code)
	}
	db.On("CachedExternalCheckSummary", mock.Anything, int64(0), int64(0), false, mock.Anything).
		Return(database.ExternalCheckSummary{}, errors.New("query failed")).Once()
	w = httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/external-checks/summary?include_native=true", nil))
	require.Equal(t, http.StatusInternalServerError, w.Code)
	db.AssertExpectations(t)
}

func TestExternalCheckSummaryAPIUsesVerifiedPartitionOnlyWhenEnabled(t *testing.T) {
	router, db, cfg := setupAPITest()
	cfg.Vars.GitHubHost = "github.com"
	cfg.Vars.ExternalCheckReconciliationEnabled = true
	cfg.Vars.RunReconciliationIntervalMinutes = 15
	router.GET("/api/external-checks/summary", NewAPIHandler(cfg, db).GetExternalCheckSummary())
	now := time.Now().UTC()
	expected := database.ExternalCheckSummary{Running: 7, Pending: 5, Stale: 8, Completed: 5563, Current: &database.ExternalCurrentCheckSummary{APICompleted: 10, Obsolete: 9, Unverified: 1, AsOf: now, FreshnessSeconds: 1800}}
	db.On("CachedExternalCheckSummaryWithVerification", mock.Anything, int64(0), int64(0), true, mock.Anything, 30*time.Minute).Return(expected, nil).Once()
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/external-checks/summary", nil))
	require.Equal(t, http.StatusOK, w.Code)
	var actual database.ExternalCheckSummary
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &actual))
	require.Equal(t, expected, actual)
	db.AssertExpectations(t)
}
