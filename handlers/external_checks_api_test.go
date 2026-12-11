package handlers

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestListCheckRunStatesAPI(t *testing.T) {
	router, db, cfg := setupAPITest()
	router.GET("/api/external-checks", NewAPIHandler(cfg, db).ListCheckRunStates())
	filter := models.CheckRunFilter{RepositoryID: 12, AppID: 88, Status: "queued", Limit: 2}
	db.On("ListCheckRunStates", mock.Anything, filter).Return([]models.CheckRunState{
		{FirstObservationID: 8},
		{FirstObservationID: 4},
	}, nil).Once()
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/external-checks?repository_id=12&app_id=88&status=queued&limit=1", nil))
	require.Equal(t, http.StatusOK, w.Code)
	var response struct {
		Checks       []models.CheckRunState `json:"checks"`
		NextBeforeID int64                  `json:"next_before_id"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
	require.Len(t, response.Checks, 1)
	require.Equal(t, int64(8), response.NextBeforeID)
	db.AssertExpectations(t)

	for _, query := range []string{"limit=0", "limit=101", "app_id=-2", "repository_id=-1", "before_id=-1", "limit=abc"} {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/external-checks?"+query, nil))
		require.Equal(t, http.StatusBadRequest, w.Code)
	}
}
