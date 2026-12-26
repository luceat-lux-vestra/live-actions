package handlers

import (
	"context"
	"github.com/gateixeira/live-actions/internal/database"
	"net/http"
	"strconv"
	"time"

	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// GetExternalCheckSummary aggregates check identities for the selected scope.
func (h *APIHandler) GetExternalCheckSummary() gin.HandlerFunc {
	return func(c *gin.Context) {
		repositoryID, repoErr := strconv.ParseInt(c.DefaultQuery("repository_id", "0"), 10, 64)
		appID, appErr := strconv.ParseInt(c.DefaultQuery("app_id", "0"), 10, 64)
		includeNative, nativeErr := strconv.ParseBool(c.DefaultQuery("include_native", "false"))
		if repoErr != nil || appErr != nil || nativeErr != nil || repositoryID < 0 || appID < -1 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid check summary scope"})
			return
		}
		excludeNative := !includeNative && h.isPublicGitHub()
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		var summary database.ExternalCheckSummary
		var err error
		if h.config.Vars.ExternalCheckReconciliationEnabled {
			freshness := h.config.GetExternalCheckVerificationFreshness()
			summary, err = h.db.CachedExternalCheckSummaryWithVerification(ctx, repositoryID, appID, excludeNative, h.config.GetExternalCheckStaleThreshold(), freshness)
		} else {
			summary, err = h.db.CachedExternalCheckSummary(ctx, repositoryID, appID, excludeNative, h.config.GetExternalCheckStaleThreshold())
		}
		if err != nil {
			logger.Logger.Error("Failed to summarize check observations", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to summarize check observations"})
			return
		}
		c.JSON(http.StatusOK, summary)
	}
}
