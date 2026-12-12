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
