package services

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/gateixeira/live-actions/internal/database"
	"github.com/gateixeira/live-actions/models"
	"github.com/gateixeira/live-actions/pkg/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// setupTestLoggerForEventOrdering initializes the logger for testing
func setupTestLoggerForEventOrdering() {
	logger.InitLogger("error") // Use error level to reduce test output
}

// createTestEvent creates a test OrderedEvent
func createTestEvent(deliveryID, eventType, orderingKey string, statusPriority int) *models.OrderedEvent {
	return &models.OrderedEvent{
		Sequence: models.EventSequence{
			EventID:    "event_" + deliveryID,
			SequenceID: 1,
			Timestamp:  time.Now(),
			DeliveryID: deliveryID,
			ReceivedAt: time.Now(),
		},
		EventType:      eventType,
		RawPayload:     []byte(`{"test": "data"}`),
		OrderingKey:    orderingKey,
		StatusPriority: statusPriority,
	}
}

func TestNewEventOrderingService(t *testing.T) {
	setupTestLoggerForEventOrdering()
	defer logger.SyncLogger()

	mockDB := new(database.MockDatabase)
	processFunc := func(_ context.Context, event *models.OrderedEvent) error {
		return nil
	}

	service := NewEventOrderingService(mockDB, processFunc)

	assert.NotNil(t, service)
	assert.Equal(t, mockDB, service.db)
	assert.NotNil(t, service.processFunc)
	assert.Equal(t, time.Second, service.flushInterval)
	assert.Equal(t, time.Duration(0), service.maxAge)
	assert.Equal(t, 500, service.batchSize)
	assert.NotNil(t, service.ctx)
	assert.NotNil(t, service.cancel)
}

func TestEventOrderingServiceAdmissionSignalsOnlyCommittedWork(t *testing.T) {
	setupTestLoggerForEventOrdering()
	db := new(database.MockDatabase)
	s := NewEventOrderingService(db, func(context.Context, *models.OrderedEvent) error { return nil })
	finish, err := s.BeginAdmission()
	require.NoError(t, err)
	defer finish()
	ev := createTestEvent("fixture", "workflow_job", "job-1", 1)
	fingerprint := sha256.Sum256(ev.RawPayload)
	db.On("AdmitWebhookEvent", mock.Anything, ev, fingerprint).Return(database.AdmissionOutcome(""), context.DeadlineExceeded).Once()
	_, err = s.AdmitEvent(context.Background(), ev, fingerprint)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, s.wake)
	db.On("AdmitWebhookEvent", mock.Anything, ev, fingerprint).Return(database.AdmissionNew, nil).Once()
	outcome, err := s.AdmitEvent(context.Background(), ev, fingerprint)
	require.NoError(t, err)
	require.Equal(t, database.AdmissionNew, outcome)
	require.Len(t, s.wake, 1)
	db.AssertExpectations(t)
}

func TestEventOrderingServiceAdmissionCloseAndDrain(t *testing.T) {
	setupTestLoggerForEventOrdering()
	s := NewEventOrderingService(new(database.MockDatabase), func(context.Context, *models.OrderedEvent) error { return nil })
	s.admissionCapacity = 1
	finish, err := s.BeginAdmission()
	require.NoError(t, err)
	require.Equal(t, 1, s.IngestQueueLen())
	_, err = s.BeginAdmission()
	require.ErrorIs(t, err, ErrIngestQueueFull)
	s.CloseAdmission()
	_, err = s.BeginAdmission()
	require.ErrorIs(t, err, ErrAdmissionClosed)
	done := make(chan struct{})
	go func() { s.Stop(); close(done) }()
	select {
	case <-done:
		t.Fatal("Stop completed before admitted handler drained")
	case <-time.After(20 * time.Millisecond):
	}
	require.NoError(t, s.ctx.Err())
	finish()
	finish() // idempotent release
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Stop did not complete")
	}
	require.ErrorIs(t, s.ctx.Err(), context.Canceled)
	require.Zero(t, s.IngestQueueLen())
}

func TestEventOrderingService_StartStop(t *testing.T) {
	setupTestLoggerForEventOrdering()
	defer logger.SyncLogger()

	mockDB := new(database.MockDatabase)
	processFunc := func(_ context.Context, event *models.OrderedEvent) error {
		return nil
	}

	service := NewEventOrderingService(mockDB, processFunc)

	// Mock expectations for the initial flush on stop
	mockDB.On("GetPendingEventsGrouped", mock.Anything, 1000).Return([]*models.OrderedEvent{}, nil)

	// Start the service
	service.Start()

	// Verify the service is running by checking if context is not done
	assert.NotNil(t, service.ctx)
	select {
	case <-service.ctx.Done():
		t.Fatal("Service context should not be done immediately after start")
	default:
		// Expected behavior
	}

	// Stop the service
	service.Stop()

	// Give some time for the goroutine to process the cancellation
	time.Sleep(50 * time.Millisecond)

	// Verify the service is stopped
	select {
	case <-service.ctx.Done():
		// Expected behavior
	default:
		t.Fatal("Service context should be done after stop")
	}

	mockDB.AssertExpectations(t)
}

func TestEventOrderingService_flushReadyEvents(t *testing.T) {
	setupTestLoggerForEventOrdering()
	defer logger.SyncLogger()

	tests := []struct {
		name         string
		mockSetup    func(*database.MockDatabase)
		expectedLogs int // Number of events we expect to be processed
	}{
		{
			name: "no pending events",
			mockSetup: func(m *database.MockDatabase) {
				m.On("GetPendingEventsByAge", mock.Anything, time.Duration(0), 500).Return([]*models.OrderedEvent{}, nil)
			},
			expectedLogs: 0,
		},
		{
			name: "multiple pending events",
			mockSetup: func(m *database.MockDatabase) {
				events := []*models.OrderedEvent{
					createTestEvent("delivery-1", "workflow_job", "job-123", 1),
					createTestEvent("delivery-2", "workflow_job", "job-456", 2),
				}
				m.On("GetPendingEventsByAge", mock.Anything, time.Duration(0), 500).Return(events, nil)
			},
			expectedLogs: 2,
		},
		{
			name: "database error",
			mockSetup: func(m *database.MockDatabase) {
				m.On("GetPendingEventsByAge", mock.Anything, time.Duration(0), 500).Return([]*models.OrderedEvent{}, errors.New("db error"))
			},
			expectedLogs: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockDB := new(database.MockDatabase)
			tt.mockSetup(mockDB)

			processedCount := 0
			var mu sync.Mutex
			processFunc := func(_ context.Context, event *models.OrderedEvent) error {
				mu.Lock()
				processedCount++
				mu.Unlock()
				return nil
			}

			service := NewEventOrderingService(mockDB, processFunc)

			// Call flushReadyEvents directly
			service.flushReadyEvents()

			// Give some time for the goroutine to process events
			time.Sleep(100 * time.Millisecond)

			mu.Lock()
			assert.Equal(t, tt.expectedLogs, processedCount)
			mu.Unlock()

			mockDB.AssertExpectations(t)
		})
	}
}

func TestEventOrderingService_flushReadyEvents_drainsBacklogAcrossIterations(t *testing.T) {
	setupTestLoggerForEventOrdering()
	defer logger.SyncLogger()

	mockDB := new(database.MockDatabase)

	// First two calls return a full batch (forcing the drain loop to keep
	// going); the third returns a partial batch which terminates the loop.
	full := func() []*models.OrderedEvent {
		events := make([]*models.OrderedEvent, 500)
		for i := 0; i < 500; i++ {
			events[i] = createTestEvent("d-"+itoa(i), "workflow_job", "k", i)
		}
		return events
	}
	partial := []*models.OrderedEvent{
		createTestEvent("d-tail-1", "workflow_job", "k", 0),
		createTestEvent("d-tail-2", "workflow_job", "k", 1),
	}

	mockDB.On("GetPendingEventsByAge", mock.Anything, time.Duration(0), 500).
		Return(full(), nil).Once()
	mockDB.On("GetPendingEventsByAge", mock.Anything, time.Duration(0), 500).
		Return(full(), nil).Once()
	mockDB.On("GetPendingEventsByAge", mock.Anything, time.Duration(0), 500).
		Return(partial, nil).Once()

	var processed int
	var mu sync.Mutex
	service := NewEventOrderingService(mockDB, func(context.Context, *models.OrderedEvent) error {
		mu.Lock()
		processed++
		mu.Unlock()
		return nil
	})

	service.flushReadyEvents()

	mu.Lock()
	got := processed
	mu.Unlock()

	assert.Equal(t, 500+500+2, got, "drain loop should pull batches until DB returns < batchSize")
	mockDB.AssertExpectations(t)
}

// itoa is a tiny helper so the test file does not need strconv just for this.
func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	neg := false
	if i < 0 {
		neg = true
		i = -i
	}
	var buf [20]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		pos--
		buf[pos] = '-'
	}
	return string(buf[pos:])
}

func TestEventOrderingService_flushAll(t *testing.T) {
	setupTestLoggerForEventOrdering()
	defer logger.SyncLogger()

	tests := []struct {
		name         string
		mockSetup    func(*database.MockDatabase)
		expectedLogs int
	}{
		{
			name: "no pending events",
			mockSetup: func(m *database.MockDatabase) {
				m.On("GetPendingEventsGrouped", mock.Anything, 1000).Return([]*models.OrderedEvent{}, nil)
			},
			expectedLogs: 0,
		},
		{
			name: "multiple pending events",
			mockSetup: func(m *database.MockDatabase) {
				events := []*models.OrderedEvent{
					createTestEvent("delivery-1", "workflow_job", "job-123", 1),
					createTestEvent("delivery-2", "workflow_run", "run-789", 3),
				}
				m.On("GetPendingEventsGrouped", mock.Anything, 1000).Return(events, nil)
			},
			expectedLogs: 2,
		},
		{
			name: "database error",
			mockSetup: func(m *database.MockDatabase) {
				m.On("GetPendingEventsGrouped", mock.Anything, 1000).Return([]*models.OrderedEvent{}, errors.New("db error"))
			},
			expectedLogs: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockDB := new(database.MockDatabase)
			tt.mockSetup(mockDB)

			processedCount := 0
			var mu sync.Mutex
			processFunc := func(_ context.Context, event *models.OrderedEvent) error {
				mu.Lock()
				processedCount++
				mu.Unlock()
				return nil
			}

			service := NewEventOrderingService(mockDB, processFunc)

			// Call flushAll directly
			service.flushAll()

			// Give some time for the goroutine to process events
			time.Sleep(100 * time.Millisecond)

			mu.Lock()
			assert.Equal(t, tt.expectedLogs, processedCount)
			mu.Unlock()

			mockDB.AssertExpectations(t)
		})
	}
}

func TestEventOrderingService_processEvents(t *testing.T) {
	setupTestLoggerForEventOrdering()
	defer logger.SyncLogger()

	tests := []struct {
		name              string
		events            []*models.OrderedEvent
		processFunc       func(context.Context, *models.OrderedEvent) error
		expectedProcessed int
		expectedErrorLogs int
	}{
		{
			name: "successful processing",
			events: []*models.OrderedEvent{
				createTestEvent("delivery-1", "workflow_job", "job-123", 1),
				createTestEvent("delivery-2", "workflow_job", "job-456", 2),
			},
			processFunc: func(_ context.Context, event *models.OrderedEvent) error {
				return nil
			},
			expectedProcessed: 2,
			expectedErrorLogs: 0,
		},
		{
			name: "processing with errors",
			events: []*models.OrderedEvent{
				createTestEvent("delivery-1", "workflow_job", "job-123", 1),
				createTestEvent("delivery-2", "workflow_job", "job-456", 2),
			},
			processFunc: func(_ context.Context, event *models.OrderedEvent) error {
				if event.Sequence.DeliveryID == "delivery-1" {
					return errors.New("processing error")
				}
				return nil
			},
			expectedProcessed: 1, // Only one succeeds
			expectedErrorLogs: 1, // One error logged
		},
		{
			name:   "empty events slice",
			events: []*models.OrderedEvent{},
			processFunc: func(_ context.Context, event *models.OrderedEvent) error {
				return nil
			},
			expectedProcessed: 0,
			expectedErrorLogs: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockDB := new(database.MockDatabase)

			processedCount := 0
			var mu sync.Mutex
			wrappedProcessFunc := func(ctx context.Context, event *models.OrderedEvent) error {
				err := tt.processFunc(ctx, event)
				if err == nil {
					mu.Lock()
					processedCount++
					mu.Unlock()
				}
				return err
			}

			service := NewEventOrderingService(mockDB, wrappedProcessFunc)

			// Call processEvents directly
			service.processEventsWithContext(context.Background(), tt.events)

			// Give some time for processing to complete
			time.Sleep(50 * time.Millisecond)

			mu.Lock()
			assert.Equal(t, tt.expectedProcessed, processedCount)
			mu.Unlock()
		})
	}
}

func TestEventOrderingService_flushWorker(t *testing.T) {
	setupTestLoggerForEventOrdering()
	defer logger.SyncLogger()

	mockDB := new(database.MockDatabase)

	// Set up expectations for periodic flush calls
	mockDB.On("GetPendingEventsByAge", mock.Anything, mock.AnythingOfType("time.Duration"), mock.AnythingOfType("int")).Return([]*models.OrderedEvent{}, nil).Maybe()

	// Set up expectations for final flush on shutdown
	mockDB.On("GetPendingEventsGrouped", mock.Anything, 1000).Return([]*models.OrderedEvent{}, nil).Once()

	processFunc := func(_ context.Context, event *models.OrderedEvent) error {
		return nil
	}

	service := NewEventOrderingService(mockDB, processFunc)

	// Override flush interval for faster testing
	service.flushInterval = 50 * time.Millisecond

	// Start the flush worker
	service.Start()

	// Let it run for a short time
	time.Sleep(120 * time.Millisecond)

	// Stop the service and wait for completion
	service.Stop()

	mockDB.AssertExpectations(t)
}

func TestEventOrderingService_ConcurrentAccess(t *testing.T) {
	setupTestLoggerForEventOrdering()
	for range 25 {
		s := NewEventOrderingService(new(database.MockDatabase), func(context.Context, *models.OrderedEvent) error { return nil })
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 75 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				finish, err := s.BeginAdmission()
				if err == nil {
					finish()
				} else if !errors.Is(err, ErrIngestQueueFull) && !errors.Is(err, ErrAdmissionClosed) {
					t.Error(err)
				}
			}()
		}
		close(start)
		s.Stop()
		wg.Wait()
		require.Zero(t, s.IngestQueueLen())
		_, err := s.BeginAdmission()
		require.ErrorIs(t, err, ErrAdmissionClosed)
	}
}

func TestEventOrderingService_ContextCancellation(t *testing.T) {
	setupTestLoggerForEventOrdering()
	defer logger.SyncLogger()

	mockDB := new(database.MockDatabase)

	// Expect the final flush call when context is cancelled
	mockDB.On("GetPendingEventsGrouped", mock.Anything, 1000).Return([]*models.OrderedEvent{}, nil).Once()

	processFunc := func(_ context.Context, event *models.OrderedEvent) error {
		return nil
	}

	service := NewEventOrderingService(mockDB, processFunc)
	service.flushInterval = 1 * time.Second // Longer interval to test cancellation

	// Start and immediately stop the service
	service.Start()
	service.Stop()

	mockDB.AssertExpectations(t)
}

func TestEventOrderingService_CustomConfiguration(t *testing.T) {
	setupTestLoggerForEventOrdering()
	defer logger.SyncLogger()

	mockDB := new(database.MockDatabase)
	processFunc := func(_ context.Context, event *models.OrderedEvent) error {
		return nil
	}

	service := NewEventOrderingService(mockDB, processFunc)

	// Test that we can modify configuration after creation
	originalFlushInterval := service.flushInterval
	originalMaxAge := service.maxAge
	originalBatchSize := service.batchSize

	// Verify default values
	assert.Equal(t, time.Second, originalFlushInterval)
	assert.Equal(t, time.Duration(0), originalMaxAge)
	assert.Equal(t, 500, originalBatchSize)

	// Modify configuration
	service.flushInterval = 2 * time.Second
	service.maxAge = 5 * time.Second
	service.batchSize = 50

	// Verify changes
	assert.Equal(t, 2*time.Second, service.flushInterval)
	assert.Equal(t, 5*time.Second, service.maxAge)
	assert.Equal(t, 50, service.batchSize)
}

func TestPersistedReplaySkipsLaterSameKeyAfterTransientFailure(t *testing.T) {
	setupTestLoggerForEventOrdering()
	defer logger.SyncLogger()
	var processed []string
	s := NewEventOrderingService(new(database.MockDatabase), func(_ context.Context, event *models.OrderedEvent) error {
		processed = append(processed, event.Sequence.DeliveryID)
		if event.Sequence.DeliveryID == "queued" {
			return errors.New("transient")
		}
		return nil
	})
	events := []*models.OrderedEvent{
		createTestEvent("queued", "workflow_job", "job_1", 1),
		createTestEvent("completed", "workflow_job", "job_1", 3),
		createTestEvent("unrelated", "workflow_job", "job_2", 3),
	}
	for _, event := range events {
		event.Persisted = true
	}
	s.processEventsWithContext(context.Background(), events)
	assert.Equal(t, []string{"queued", "unrelated"}, processed)
}
