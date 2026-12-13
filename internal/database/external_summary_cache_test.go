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

func TestExternalSummaryCacheOneFlightAcrossInvalidations(t *testing.T) {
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
	require.NotNil(t, c.flights[key])
	c.mu.Unlock()
	close(release)
	require.NoError(t, <-done)
	next, err := c.get(ctx, key, load)
	require.NoError(t, err)
	require.EqualValues(t, 2, next.Running)
}

type cacheWaitContext struct {
	context.Context
	waiting chan struct{}
}

func (c cacheWaitContext) Done() <-chan struct{} {
	select {
	case c.waiting <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

func TestExternalSummaryCachePostInsertCallerWaitsForFreshFlight(t *testing.T) {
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
	first := make(chan ExternalCheckSummary, 1)
	second := make(chan ExternalCheckSummary, 1)
	errs := make(chan error, 2)
	go func() {
		v, err := c.get(ctx, key, load)
		first <- v
		errs <- err
	}()
	<-started
	c.invalidate()
	waiting := make(chan struct{}, 1)
	go func() {
		v, err := c.get(cacheWaitContext{ctx, waiting}, key, load)
		second <- v
		errs <- err
	}()
	<-waiting
	close(release)
	require.EqualValues(t, 1, (<-first).Running)
	require.EqualValues(t, 2, (<-second).Running)
	require.NoError(t, <-errs)
	require.NoError(t, <-errs)
	require.EqualValues(t, 2, calls.Load())
}
