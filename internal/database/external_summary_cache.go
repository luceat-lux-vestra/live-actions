package database

import (
	"context"
	"fmt"
	"sync"
	"time"
)

const (
	externalSummaryTTL = 2 * time.Second
	externalSummaryTimeout = 4 * time.Second
	externalSummaryMaxEntries = 64
	externalSummaryMaxFlights = 2
)

type externalSummaryKey struct {
	repositoryID, appID int64
	excludeNative bool
	maxAge time.Duration
}

type externalSummaryEntry struct {
	value ExternalCheckSummary
	expires time.Time
}

type externalSummaryFlightKey struct {
	scope externalSummaryKey
	generation uint64
}

type externalSummaryFlight struct {
	done chan struct{}
	value ExternalCheckSummary
	err error
}

type externalSummaryCache struct {
	mu sync.Mutex
	generation uint64
	entries map[externalSummaryKey]externalSummaryEntry
	flights map[externalSummaryFlightKey]*externalSummaryFlight
}

func cloneExternalSummary(value ExternalCheckSummary) ExternalCheckSummary {
	if value.Active != nil {
		active := make([]ExternalActiveCheck, len(value.Active))
		copy(active, value.Active)
		for i := range active {
			if active[i].StartedAt != nil {
				started := *active[i].StartedAt
				active[i].StartedAt = &started
			}
		}
		value.Active = active
	}
	return value
}

func (c *externalSummaryCache) invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	c.entries = nil
}

func (c *externalSummaryCache) get(ctx context.Context, key externalSummaryKey, load func(context.Context) (ExternalCheckSummary, error)) (ExternalCheckSummary, error) {
	if err := ctx.Err(); err != nil {
		return ExternalCheckSummary{}, err
	}
	c.mu.Lock()
	if entry, ok := c.entries[key]; ok && time.Now().Before(entry.expires) {
		c.mu.Unlock()
		return cloneExternalSummary(entry.value), nil
	}
	flightKey := externalSummaryFlightKey{scope: key, generation: c.generation}
	flight := c.flights[flightKey]
	if flight == nil {
		if len(c.flights) >= externalSummaryMaxFlights {
			c.mu.Unlock()
			return ExternalCheckSummary{}, fmt.Errorf("external summary query capacity reached")
		}
		if c.flights == nil {
			c.flights = make(map[externalSummaryFlightKey]*externalSummaryFlight)
		}
		flight = &externalSummaryFlight{done: make(chan struct{})}
		c.flights[flightKey] = flight
		go c.refresh(flightKey, flight, load)
	}
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return ExternalCheckSummary{}, ctx.Err()
	case <-flight.done:
		if err := ctx.Err(); err != nil {
			return ExternalCheckSummary{}, err
		}
		// The completed query is a valid snapshot for its existing waiters.
		// refresh independently prevents invalidated snapshots from entering
		// the cache; do not require ingestion to pause before answering.
		return cloneExternalSummary(flight.value), flight.err
	}
}

func (c *externalSummaryCache) refresh(key externalSummaryFlightKey, flight *externalSummaryFlight, load func(context.Context) (ExternalCheckSummary, error)) {
	ctx, cancel := context.WithTimeout(context.Background(), externalSummaryTimeout)
	defer cancel()
	value, err := load(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	flight.value, flight.err = value, err
	if err == nil && c.generation == key.generation {
		if len(c.entries) >= externalSummaryMaxEntries {
			// A bounded wholesale eviction avoids retaining arbitrary user scopes.
			c.entries = nil
		}
		if c.entries == nil {
			c.entries = make(map[externalSummaryKey]externalSummaryEntry)
		}
		c.entries[key.scope] = externalSummaryEntry{value: value, expires: time.Now().Add(externalSummaryTTL)}
	}
	delete(c.flights, key)
	close(flight.done)
}
