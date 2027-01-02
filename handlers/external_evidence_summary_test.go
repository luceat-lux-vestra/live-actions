package handlers

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestExternalEvidenceSummaryAPI(t *testing.T) {
	router, db, cfg := setupAPITest()
	h := NewAPIHandler(cfg, db)
	router.GET("/api/commit-statuses/summary", h.GetCommitStatusSummary())
	router.GET("/api/review-activity/summary", h.GetReviewActivitySummary())
	db.On("SummarizeCommitStatuses", mock.Anything, int64(12), "ci/build", mock.Anything).
		Return(database.CommitStatusSummary{Pending: 3}, nil).Once()
	db.On("SummarizeReviewActivity", mock.Anything, mock.Anything, mock.Anything).
		Return(database.ReviewActivitySummary{Requested: 2}, nil).Once()
	for _, tc := range []struct {
		path string
		code int
		body string
	}{
		{"/api/commit-statuses/summary?repository_id=12&context=ci/build", http.StatusOK, `"pending":3`},
		{"/api/review-activity/summary", http.StatusOK, `"requested":2`},
		{"/api/commit-statuses/summary?repository_id=-1", http.StatusBadRequest, "Invalid"},
	} {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
		require.Equal(t, tc.code, w.Code)
		require.Contains(t, w.Body.String(), tc.body)
	}
	db.AssertExpectations(t)
}
