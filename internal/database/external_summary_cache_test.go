package database

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestExternalSummaryCacheInvalidationAndCopies(t *testing.T) {
	var c externalSummaryCache
	var calls atomic.Int64
	key := externalSummaryKey{maxAge: time.Hour}
	started := time.Now()
	load := func(context.Context) (ExternalCheckSummary, error) {
		return ExternalCheckSummary{Running: calls.Add(1), Active: []ExternalActiveCheck{{StartedAt: &started}}}, nil
	}
	first, err := c.get(context.Background(), key, load)
	require.NoError(t, err)
	first.Active[0].StartedAt = nil
	second, err := c.get(context.Background(), key, load)
	require.NoError(t, err)
	require.EqualValues(t, 1, second.Running)
	require.NotNil(t, second.Active[0].StartedAt)
	c.invalidate()
	third, err := c.get(context.Background(), key, load)
	require.NoError(t, err)
	require.EqualValues(t, 2, third.Running)
}

func TestExternalSummaryCacheCoalescesAndDoesNotCacheFailures(t *testing.T) {
	var c externalSummaryCache
	var calls atomic.Int64
	key := externalSummaryKey{maxAge: time.Hour}
	started, release := make(chan struct{}), make(chan struct{})
	load := func(context.Context) (ExternalCheckSummary, error) {
		calls.Add(1)
		close(started)
		<-release
		return ExternalCheckSummary{Running: 1}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	results := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := c.get(ctx, key, load)
			results <- err
		}()
	}
	<-started
	close(release)
	require.NoError(t, <-results)
	require.NoError(t, <-results)
	require.EqualValues(t, 1, calls.Load())
	c.invalidate()
	bad := func(context.Context) (ExternalCheckSummary, error) {
		return ExternalCheckSummary{}, errors.New("unavailable")
	}
	_, err := c.get(ctx, key, bad)
	require.Error(t, err)
	_, err = c.get(ctx, key, func(context.Context) (ExternalCheckSummary, error) {
		return ExternalCheckSummary{}, nil
	})
	require.NoError(t, err)
}

func TestExternalSummaryCacheReturnsInvalidatedFlightWithoutCaching(t *testing.T) {
	var c externalSummaryCache
	var calls atomic.Int64
	key := externalSummaryKey{maxAge: time.Hour}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first, err := c.get(ctx, key, func(context.Context) (ExternalCheckSummary, error) {
		n := calls.Add(1)
		// Simulate an insert during every successful query. The old retry
		// loop could never return a snapshot under these conditions.
		c.invalidate()
		return ExternalCheckSummary{Running: n}, nil
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, first.Running)
	require.EqualValues(t, 1, calls.Load())
	load := func(context.Context) (ExternalCheckSummary, error) {
		return ExternalCheckSummary{Running: calls.Add(1)}, nil
	}
	second, err := c.get(ctx, key, load)
	require.NoError(t, err)
	require.EqualValues(t, 2, second.Running)
	third, err := c.get(ctx, key, load)
	require.NoError(t, err)
	require.EqualValues(t, 2, third.Running)
	require.EqualValues(t, 2, calls.Load())
}

func TestExternalSummaryCacheDoesNotStartQueriesWithoutCallers(t *testing.T) {
	var c externalSummaryCache
	key := externalSummaryKey{maxAge: time.Hour}
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	load := func(context.Context) (ExternalCheckSummary, error) {
		n := calls.Add(1)
		if n == 1 {
			close(started)
			<-release
		}
		return ExternalCheckSummary{Running: n}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := c.get(ctx, key, load)
		done <- err
	}()
	<-started
	c.invalidate()
	c.mu.Lock()
	require.Len(t, c.flights, 1)
	require.NotNil(t, c.flights[externalSummaryFlightKey{scope: key, generation: 0}])
	c.mu.Unlock()
	close(release)
	require.NoError(t, <-done)
	next, err := c.get(ctx, key, load)
	require.NoError(t, err)
	require.EqualValues(t, 2, next.Running)
}

func TestExternalSummaryCacheSuccessorCompletesBeforePredecessor(t *testing.T) {
	var c externalSummaryCache
	key := externalSummaryKey{maxAge: time.Hour}
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	load := func(ctx context.Context) (ExternalCheckSummary, error) {
		n := calls.Add(1)
		if n == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ExternalCheckSummary{}, ctx.Err()
			}
		}
		return ExternalCheckSummary{Running: n}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	defer close(release)
	first := make(chan ExternalCheckSummary, 1)
	errs := make(chan error, 1)
	go func() {
		v, err := c.get(ctx, key, load)
		first <- v
		errs <- err
	}()
	<-started
	c.invalidate()
	second, err := c.get(ctx, key, load)
	require.NoError(t, err)
	require.EqualValues(t, 2, second.Running)
	// The old query has not been released. The newer result is cached.
	cached, err := c.get(ctx, key, load)
	require.NoError(t, err)
	require.EqualValues(t, 2, cached.Running)
	require.EqualValues(t, 2, calls.Load())
	select {
	case <-first:
		t.Fatal("predecessor unexpectedly completed")
	default:
	}
}

func TestExternalSummaryShutdownCancelsAndJoinsFlights(t *testing.T) {
	var cache externalSummaryCache
	started := make(chan struct{}, 2)
	finished := make(chan struct{}, 2)
	results := make(chan error, 2)
	load := func(ctx context.Context) (ExternalCheckSummary, error) {
		started <- struct{}{}
		<-ctx.Done()
		finished <- struct{}{}
		return ExternalCheckSummary{}, ctx.Err()
	}
	for _, id := range []int64{1, 2} {
		go func() {
			_, err := cache.get(context.Background(), externalSummaryKey{repositoryID: id}, load)
			results <- err
		}()
	}
	<-started
	<-started
	cache.stop()
	require.Len(t, finished, 2)
	require.ErrorIs(t, <-results, context.Canceled)
	require.ErrorIs(t, <-results, context.Canceled)
	_, err := cache.get(context.Background(), externalSummaryKey{repositoryID: 3}, load)
	require.ErrorIs(t, err, context.Canceled)
	cache.stop()
}
