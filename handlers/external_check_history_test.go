package handlers

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestExternalCheckHistoryAPI(t *testing.T) {
	router, db, cfg := setupAPITest()
	cfg.Vars.GitHubHost = "github.com"
	router.GET("/api/external-checks/history", NewAPIHandler(cfg, db).GetExternalCheckHistory())
	db.On("GetExternalCheckHistory", mock.Anything, int64(12), int64(88), true,
		mock.Anything, mock.Anything, 5*time.Minute).
		Return(database.ExternalCheckHistory{Completed: 3}, nil).Once()
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/external-checks/history?repository_id=12&app_id=88&period=hour", nil))
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"completed":3`)
	for _, query := range []string{"period=year", "repository_id=-1", "app_id=-2", "include_native=bad"} {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/external-checks/history?"+query, nil))
		require.Equal(t, http.StatusBadRequest, w.Code)
	}
	db.AssertExpectations(t)
}
