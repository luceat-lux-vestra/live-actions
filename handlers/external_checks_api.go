package handlers

import (
	"database/sql"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gateixeira/live-actions/internal/config"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// GetCheckRunState returns a single observed check state. It does not contact
// GitHub or expose raw webhook payloads or headers.
func (h *APIHandler) GetCheckRunState() gin.HandlerFunc {
	return func(c *gin.Context) {
		repositoryID, repoErr := strconv.ParseInt(c.Param("repository_id"), 10, 64)
		checkRunID, checkErr := strconv.ParseInt(c.Param("check_run_id"), 10, 64)
		if repoErr != nil || checkErr != nil || repositoryID <= 0 || checkRunID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid check identity"})
			return
		}
		state, err := h.db.GetCheckRunState(c.Request.Context(), repositoryID, checkRunID)
		if errors.Is(err, sql.ErrNoRows) {
			c.JSON(http.StatusNotFound, gin.H{"error": "Check not found"})
			return
		}
		if err != nil {
			logger.Logger.Error("Failed to retrieve check state", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to retrieve check state"})
			return
		}
		c.JSON(http.StatusOK, state)
	}
}

// GetExternalCheckVerification returns the independently verified GitHub API
// snapshot, never a synchronous provider query or a native execution count.
// Missing, stale-revision, or disabled verification remains null.
func (h *APIHandler) GetExternalCheckVerification() gin.HandlerFunc {
	return func(c *gin.Context) {
		repositoryID, repoErr := strconv.ParseInt(c.Param("repository_id"), 10, 64)
		checkRunID, checkErr := strconv.ParseInt(c.Param("check_run_id"), 10, 64)
		if repoErr != nil || checkErr != nil || repositoryID <= 0 || checkRunID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid check identity"})
			return
		}
		if h.config == nil || !h.config.Vars.ExternalCheckReconciliationEnabled {
			c.JSON(http.StatusOK, gin.H{"enabled": false, "verification": nil})
			return
		}
		verification, err := h.db.GetExternalCheckVerification(c.Request.Context(), repositoryID, checkRunID)
		if errors.Is(err, sql.ErrNoRows) {
			c.JSON(http.StatusOK, gin.H{"enabled": true, "verification": nil})
			return
		}
		if err != nil {
			logger.Logger.Error("Failed to retrieve external verification", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to retrieve external verification"})
			return
		}
		// A recheck is merely eligible at this timestamp, not guaranteed
		// or proof of provider execution between reads.
		recheckAfter := time.Duration(h.config.Vars.RunReconciliationIntervalMinutes) * time.Minute
		if verification.Status == "completed" {
			recheckAfter = max(recheckAfter, config.ExternalCheckTerminalRecheck)
		}
		if verification.PRScope == "obsolete" || verification.PRScope == "unknown" || verification.PRScope == "unassociated" {
			recheckAfter = max(recheckAfter, config.ExternalCheckObsoleteRecheck)
		}
		c.JSON(http.StatusOK, gin.H{"enabled": true, "verification": verification, "recheck_due_at": verification.VerifiedAt.Add(recheckAfter), "expires_at": verification.VerifiedAt.Add(h.config.GetExternalCheckVerificationFreshness())})
	}
}

// ListCheckRunStates returns observed checks in descending first-observation
// order. The exclusive cursor is stable for a retained check identity.
func (h *APIHandler) ListCheckRunStates() gin.HandlerFunc {
	return func(c *gin.Context) {
		repositoryID, repoErr := strconv.ParseInt(c.DefaultQuery("repository_id", "0"), 10, 64)
		appID, appErr := strconv.ParseInt(c.DefaultQuery("app_id", "0"), 10, 64)
		beforeID, cursorErr := strconv.ParseInt(c.DefaultQuery("before_id", "0"), 10, 64)
		limit, limitErr := strconv.Atoi(c.DefaultQuery("limit", "25"))
		status := c.Query("status")
		includeNative, nativeErr := strconv.ParseBool(c.DefaultQuery("include_native", "false"))
		if repoErr != nil || appErr != nil || cursorErr != nil || limitErr != nil || nativeErr != nil ||
			repositoryID < 0 || appID < -1 || beforeID < 0 || limit < 1 || limit > 100 || !models.ValidNativeStateFilter(status) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid check filters or pagination"})
			return
		}
		// Only classify GitHub-owned Actions metadata for the configured public
		// GitHub host. Unknown/Enterprise sources remain visible by default.
		publicGitHub := h.isPublicGitHub()
		filter := models.CheckRunFilter{
			RepositoryID: repositoryID, AppID: appID, Status: status,
			BeforeID: beforeID, Limit: limit + 1,
			ExcludeNativeActions: publicGitHub && !includeNative,
		}
		states, err := h.db.ListCheckRunStates(c.Request.Context(), filter)
		if err != nil {
			logger.Logger.Error("Failed to list observed checks", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to list observed checks"})
			return
		}
		var nextBeforeID int64
		if len(states) > limit {
			states = states[:limit]
			nextBeforeID = states[len(states)-1].FirstObservationID
		}
		if states == nil {
			states = []models.CheckRunState{}
		}
		c.JSON(http.StatusOK, gin.H{"checks": states, "next_before_id": nextBeforeID})
	}
}

// GetCheckRunOptions returns dynamically discovered filter identities.
func (h *APIHandler) GetCheckRunOptions() gin.HandlerFunc {
	return func(c *gin.Context) {
		options, err := h.db.GetCheckRunOptions(c.Request.Context())
		if err != nil {
			logger.Logger.Error("Failed to discover check options", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to discover check options"})
			return
		}
		c.JSON(http.StatusOK, options)
	}
}

// isPublicGitHub treats the default HTTPS port as equivalent to no port.
// Other ports and Enterprise hosts do not imply public GitHub app identity.
func (h *APIHandler) isPublicGitHub() bool {
	if h.config == nil {
		return false
	}
	host := h.config.Vars.GitHubHost
	return strings.EqualFold(host, "github.com") || strings.EqualFold(host, "github.com:443")
}
