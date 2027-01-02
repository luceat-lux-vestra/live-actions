package handlers

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/gateixeira/live-actions/internal/services"
	"github.com/gin-gonic/gin"
)

type currentPRSummaryProvider interface {
	Summary(context.Context, int64, int64, bool) (services.CurrentPROverview, error)
}

// SetCurrentPRProjection is called only during optional server initialization.
func (h *APIHandler) SetCurrentPRProjection(provider currentPRSummaryProvider) {
	h.currentPR = provider
}

// This endpoint reads local immutable samples and current local inventory;
// it cannot trigger a GitHub API request. Retained history/legacy endpoints
// retain their existing schema and semantics.
func (h *APIHandler) GetCurrentPRSummary() gin.HandlerFunc {
	return func(c *gin.Context) {
		repo, er := strconv.ParseInt(c.DefaultQuery("repository_id", "0"), 10, 64)
		app, ea := strconv.ParseInt(c.DefaultQuery("app_id", "0"), 10, 64)
		includeNative, en := strconv.ParseBool(c.DefaultQuery("include_native", "false"))
		if er != nil || ea != nil || en != nil || repo < 0 || app < -1 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid current PR scope"})
			return
		}
		if h.currentPR == nil {
			c.JSON(http.StatusOK, services.CurrentPROverview{Enabled: false, AsOf: time.Now().UTC()})
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		summary, err := h.currentPR.Summary(ctx, repo, app, !includeNative && h.isPublicGitHub())
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Current PR inventory unavailable"})
			return
		}
		c.JSON(http.StatusOK, summary)
	}
}
