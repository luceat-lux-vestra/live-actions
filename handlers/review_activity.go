package handlers

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/gateixeira/live-actions/models"
	"github.com/gin-gonic/gin"
)

// Bounded synchronous persistence avoids retaining comment bodies in the spill queue.
func (h *WebhookHandler) ingestReviewActivity(eventType, deliveryID string, data []byte) IngestResult {
	a, recognized, err := models.DecodeReviewActivity(eventType, data)
	if err != nil {
		return IngestResult{Status: http.StatusBadRequest, Message: "Invalid review activity"}
	}
	if !recognized {
		return IngestResult{Status: http.StatusOK, Message: "Unrecognized review activity"}
	}
	a.ReceivedAt = time.Now().UTC()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	inserted, err := h.db.StoreReviewActivity(ctx, a, deliveryID)
	if err != nil {
		return IngestResult{Status: http.StatusServiceUnavailable, Message: "Review activity persistence failed; redelivery required"}
	}
	if inserted {
		SendExternalChecksUpdate()
	}
	return IngestResult{Status: http.StatusAccepted, Message: "Review activity persisted"}
}

func (h *APIHandler) ListReviewActivity() gin.HandlerFunc {
	return func(c *gin.Context) {
		before, e1 := strconv.ParseInt(c.DefaultQuery("before_id", "0"), 10, 64)
		limit, e2 := strconv.Atoi(c.DefaultQuery("limit", "25"))
		if e1 != nil || e2 != nil || before < 0 || limit < 1 || limit > 100 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid review activity pagination"})
			return
		}
		activity, err := h.db.ListReviewActivity(c.Request.Context(), before, limit+1)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to list review activity"})
			return
		}
		var next int64
		if len(activity) > limit {
			activity = activity[:limit]
			next = activity[len(activity)-1].ID
		}
		if activity == nil {
			activity = []models.ReviewActivity{}
		}
		c.JSON(http.StatusOK, gin.H{"activity": activity, "next_before_id": next})
	}
}
