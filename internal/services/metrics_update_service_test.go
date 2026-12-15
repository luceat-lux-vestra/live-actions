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
	require.Equal(t, []models.MetricsUpdateEvent{first}, published)
	db.AssertExpectations(t)
	db.AssertNotCalled(t, "InsertMetricsSnapshot", mock.Anything, mock.Anything, mock.Anything)
	db.AssertNotCalled(t, "GetCurrentJobCountsByLabel", mock.Anything)
}

func TestMetricsServiceRefreshesBeforeNextSample(t *testing.T) {
	setupTestLogger()
	db := new(database.MockDatabase)
	first := models.MetricsUpdateEvent{Epoch: "server", Revision: 1}
	second := models.MetricsUpdateEvent{RunningJobs: 2, RunningRuns: 1, Epoch: "server", Revision: 2}
	db.On("ObserveJobCounts", mock.Anything).Return(first, nil).Once()
	db.On("ObserveJobCounts", mock.Anything).Return(second, nil).Once()
	db.On("GetCurrentJobCountsByLabel", mock.Anything).Return([]database.LabelJobCount{}, nil).Once()
	db.On("InsertMetricsSnapshot", mock.Anything, 0, 0).Return(nil).Once()
	published := make(chan models.MetricsUpdateEvent, 2)
	service := NewMetricsUpdateService(db, time.Hour, context.Background(), func(update models.MetricsUpdateEvent) {
		published <- update
	})
	go service.Start()
	defer service.Stop()
	receive := func(expected models.MetricsUpdateEvent) {
		t.Helper()
		select {
		case update := <-published:
			require.Equal(t, expected, update)
		case <-time.After(time.Second):
			t.Fatal("count update did not arrive before the next periodic sample")
		}
	}
	receive(first)
	service.RequestCountRefresh()
	receive(second)
	db.AssertExpectations(t)
}

func TestCountRefreshBurstKeepsTrailingObservation(t *testing.T) {
	setupTestLogger()
	db := new(database.MockDatabase)
	for i := int64(1); i <= 3; i++ {
		db.On("ObserveJobCounts", mock.Anything).Return(models.MetricsUpdateEvent{Epoch: "server", Revision: i, RunningJobs: int(i - 1)}, nil).Once()
	}
	db.On("GetCurrentJobCountsByLabel", mock.Anything).Return([]database.LabelJobCount{}, nil).Once()
	db.On("InsertMetricsSnapshot", mock.Anything, 0, 0).Return(nil).Once()
	type publication struct {
		revision int64
		at       time.Time
	}
	published := make(chan publication, 3)
	var service *MetricsUpdateService
	service = NewMetricsUpdateService(db, time.Hour, context.Background(), func(update models.MetricsUpdateEvent) {
		// Enqueue the burst before the worker returns from publication and
		// starts its cooldown. No scheduler timing assumption is needed.
		if update.Revision == 2 {
			for i := 0; i < 100; i++ {
				service.RequestCountRefresh()
			}
		}
		published <- publication{update.Revision, time.Now()}
	})
	go service.Start()
	defer service.Stop()
	receive := func() publication {
		t.Helper()
		select {
		case update := <-published:
			return update
		case <-time.After(time.Second):
			t.Fatal("count refresh did not publish")
			return publication{}
		}
	}
	require.Equal(t, int64(1), receive().revision)
	service.RequestCountRefresh()
	first := receive()
	require.Equal(t, int64(2), first.revision)
	trailing := receive()
	require.Equal(t, int64(3), trailing.revision)
	require.GreaterOrEqual(t, trailing.at.Sub(first.at), minCountRefreshInterval)
	db.AssertExpectations(t)
}

func TestPeriodicObservationPublishesAfterInterveningRESTRead(t *testing.T) {
	setupTestLogger()
	db := new(database.MockDatabase)
	first := models.MetricsUpdateEvent{Epoch: "server", Revision: 10}
	rest := models.MetricsUpdateEvent{Epoch: "server", Revision: 11, RunningJobs: 1}
	corrective := models.MetricsUpdateEvent{Epoch: "server", Revision: 12}
	next := corrective
	db.On("ObserveJobCounts", mock.Anything).Return(first, nil).Times(3)
	db.On("ObserveJobCounts", mock.Anything).Return(rest, nil).Once()
	db.On("ObserveJobCounts", mock.Anything).Return(corrective, nil).Once()
	db.On("ObserveJobCounts", mock.Anything).Return(next, nil).Once()
	db.On("GetCurrentJobCountsByLabel", mock.Anything).Return([]database.LabelJobCount{}, nil).Times(4)
	db.On("InsertMetricsSnapshot", mock.Anything, 0, 0).Return(nil).Times(4)
	var published []models.MetricsUpdateEvent
	service := NewMetricsUpdateService(db, time.Second, context.Background(), func(update models.MetricsUpdateEvent) {
		published = append(published, update)
	})
	defer service.cancel()
	service.updateMetrics()
	// An identical REST read shares the initial revision and does not
	// itself create a new state.
	unchanged, err := db.ObserveJobCounts(context.Background())
	require.NoError(t, err)
	require.Equal(t, first, unchanged)
	service.updateMetrics()
	require.Equal(t, []models.MetricsUpdateEvent{first}, published)
	// REST observes a transient running job between worker samples.
	observed, err := db.ObserveJobCounts(context.Background())
	require.NoError(t, err)
	require.Equal(t, rest, observed)
	service.updateMetrics()
	service.updateMetrics()
	require.Equal(t, []models.MetricsUpdateEvent{first, corrective}, published)
	require.Greater(t, published[1].Revision, rest.Revision)
	require.Zero(t, published[1].RunningJobs)
	db.AssertExpectations(t)
}
