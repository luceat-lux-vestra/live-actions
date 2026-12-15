package handlers

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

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
