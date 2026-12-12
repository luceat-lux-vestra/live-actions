package handlers

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

func (h *APIHandler) GetCommitStatusSummary() gin.HandlerFunc {
	return func(c *gin.Context) {
		repositoryID, err := strconv.ParseInt(c.DefaultQuery("repository_id", "0"), 10, 64)
		contextName := c.Query("context")
		if err != nil || repositoryID < 0 || !models.ValidCommitStatusContextFilter(contextName) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid commit status summary scope"})
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		summary, err := h.db.SummarizeCommitStatuses(ctx, repositoryID, contextName, time.Now().Add(-h.config.GetExternalCheckStaleThreshold()))
		if err != nil {
			logger.Logger.Error("Failed to summarize commit statuses", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to summarize commit statuses"})
			return
		}
		c.JSON(http.StatusOK, summary)
	}
}

func (h *APIHandler) GetReviewActivitySummary() gin.HandlerFunc {
	return func(c *gin.Context) {
		until := time.Now().UTC().Truncate(time.Millisecond).Add(time.Millisecond)
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		summary, err := h.db.SummarizeReviewActivity(ctx, until.Add(-24*time.Hour), until)
		if err != nil {
			logger.Logger.Error("Failed to summarize review activity", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to summarize review activity"})
			return
		}
		c.JSON(http.StatusOK, summary)
	}
}
