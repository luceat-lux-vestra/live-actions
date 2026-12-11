package handlers

import (
	"database/sql"
	"errors"
	"net/http"
	"strconv"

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
