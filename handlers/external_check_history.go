package handlers

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

func externalHistoryWindow(period string) (time.Duration, time.Duration, bool) {
	switch period {
	case "hour":
		return time.Hour, 5 * time.Minute, true
	case "day":
		return 24 * time.Hour, time.Hour, true
	case "week":
		return 7 * 24 * time.Hour, 6 * time.Hour, true
	case "month":
		return 30 * 24 * time.Hour, 24 * time.Hour, true
	default:
		return 0, 0, false
	}
}

// GetExternalCheckHistory returns only observed representative completions,
// scoped identically to the current summary.
func (h *APIHandler) GetExternalCheckHistory() gin.HandlerFunc {
	return func(c *gin.Context) {
		repositoryID, repoErr := strconv.ParseInt(c.DefaultQuery("repository_id", "0"), 10, 64)
		appID, appErr := strconv.ParseInt(c.DefaultQuery("app_id", "0"), 10, 64)
		includeNative, nativeErr := strconv.ParseBool(c.DefaultQuery("include_native", "false"))
		window, bucket, validPeriod := externalHistoryWindow(c.DefaultQuery("period", "day"))
		if repoErr != nil || appErr != nil || nativeErr != nil || repositoryID < 0 || appID < -1 || !validPeriod {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid check history scope or period"})
			return
		}
		until := time.Now().UTC().Truncate(time.Second).Add(time.Second)
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		history, err := h.db.GetExternalCheckHistory(ctx, repositoryID, appID, !includeNative && h.isPublicGitHub(), until.Add(-window), until, bucket)
		if err != nil {
			logger.Logger.Error("Failed to query check history", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to query check history"})
			return
		}
		c.JSON(http.StatusOK, history)
	}
}
