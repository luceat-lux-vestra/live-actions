package handlers

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestExternalCheckVerificationAPISeparatesDisabledMissingAndSnapshot(t *testing.T) {
	router, db, cfg := setupAPITest()
	router.GET("/api/external-checks/:repository_id/:check_run_id/verification", NewAPIHandler(cfg, db).GetExternalCheckVerification())
	url := "/api/external-checks/12/41/verification"
	get := func() (int, map[string]any) {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, url, nil))
		var result map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		return w.Code, result
	}
	cfg.Vars.ExternalCheckReconciliationEnabled = false
	code, result := get()
	require.Equal(t, 200, code)
	require.Equal(t, false, result["enabled"])
	require.Nil(t, result["verification"])
	cfg.Vars.ExternalCheckReconciliationEnabled = true
	cfg.Vars.RunReconciliationIntervalMinutes = 15
	cfg.Vars.RunReconciliationMinAgeMinutes = 60
	db.On("GetExternalCheckVerification", mock.Anything, int64(12), int64(41)).Return(models.ExternalCheckVerification{}, sql.ErrNoRows).Once()
	code, result = get()
	require.Equal(t, 200, code)
	require.Equal(t, true, result["enabled"])
	require.Nil(t, result["verification"])
	verification := models.ExternalCheckVerification{RepositoryID: 12, CheckRunID: 41, ObservationRevision: 11, VerifiedAt: time.Now().UTC(), Status: "completed", Conclusion: "failure"}
	db.On("GetExternalCheckVerification", mock.Anything, int64(12), int64(41)).Return(verification, nil).Once()
	code, result = get()
	require.Equal(t, 200, code)
	snapshot := result["verification"].(map[string]any)
	require.Equal(t, "completed", snapshot["status"])
	require.Equal(t, "failure", snapshot["conclusion"])
	require.NotEmpty(t, snapshot["verified_at"])
	due, err := time.Parse(time.RFC3339Nano, result["recheck_due_at"].(string))
	require.NoError(t, err)
	require.True(t, due.Equal(verification.VerifiedAt.Add(time.Hour)))
	require.NotContains(t, result, "observation")
	db.AssertExpectations(t)
}

func TestExternalCheckVerificationAPIRouteUsesExistingProtection(t *testing.T) {
	router, db, cfg := setupAPITest()
	cfg.Vars.ExternalCheckReconciliationEnabled = true
	handler := NewAPIHandler(cfg, db)
	router.GET("/api/external-checks/:repository_id/:check_run_id", ValidateOrigin(), handler.GetCheckRunState())
	router.GET("/api/external-checks/:repository_id/:check_run_id/verification", ValidateOrigin(), handler.GetExternalCheckVerification())
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/external-checks/12/41/verification", nil))
	require.Equal(t, http.StatusForbidden, w.Code)
	db.AssertNotCalled(t, "GetExternalCheckVerification", mock.Anything, mock.Anything, mock.Anything)
}
