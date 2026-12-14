package services

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestMetricsUpdateServicePublishesExistingObservation(t *testing.T) {
	setupTestLogger()
	db := new(database.MockDatabase)
	first := models.MetricsUpdateEvent{RunningJobs: 1, Epoch: "server", Revision: 1}
	second := first
	second.Revision = 2
	db.On("ObserveJobCounts", mock.Anything).Return(first, nil).Once()
	db.On("ObserveJobCounts", mock.Anything).Return(second, nil).Once()
	db.On("ObserveJobCounts", mock.Anything).Return(models.MetricsUpdateEvent{}, errors.New("unavailable")).Once()
	db.On("GetCurrentJobCountsByLabel", mock.Anything).Return([]database.LabelJobCount{}, nil).Twice()
	db.On("InsertMetricsSnapshot", mock.Anything, 1, 0).Return(nil).Twice()
	var published []models.MetricsUpdateEvent
	service := NewMetricsUpdateService(db, time.Second, context.Background(), func(update models.MetricsUpdateEvent) {
		published = append(published, update)
	})
	defer service.cancel()
	service.updateMetrics()
	service.updateMetrics()
	service.updateMetrics()
	require.Equal(t, []models.MetricsUpdateEvent{first}, published)
	db.AssertExpectations(t)
}

func TestCommittedCountRefreshUsesBoundedMailboxAndSkipsHistory(t *testing.T) {
	setupTestLogger()
	db := new(database.MockDatabase)
	first := models.MetricsUpdateEvent{RunningJobs: 1, RunningRuns: 1, Epoch: "server", Revision: 1}
	second := first
	second.Revision++
	db.On("ObserveJobCounts", mock.Anything).Return(first, nil).Once()
	db.On("ObserveJobCounts", mock.Anything).Return(second, nil).Once()
	var published []models.MetricsUpdateEvent
	service := NewMetricsUpdateService(db, time.Hour, context.Background(), func(update models.MetricsUpdateEvent) {
		published = append(published, update)
	})
	defer service.cancel()
	for i := 0; i < 100; i++ {
		service.RequestCountRefresh()
	}
	require.Len(t, service.refresh, 1)
	<-service.refresh
	service.refreshCounts()
	service.RequestCountRefresh()
	<-service.refresh
	service.refreshCounts()
	require.Equal(t, []models.MetricsUpdateEvent{first, second}, published)
	db.AssertExpectations(t)
	db.AssertNotCalled(t, "InsertMetricsSnapshot", mock.Anything, mock.Anything, mock.Anything)
	db.AssertNotCalled(t, "GetCurrentJobCountsByLabel", mock.Anything)
}
