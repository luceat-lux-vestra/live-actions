package database

import (
	"context"
	"sync"
	"time"
)

const (
	externalSummaryTTL        = 2 * time.Second
	externalSummaryTimeout    = 4 * time.Second
	externalSummaryMaxEntries = 64
	externalSummaryMaxFlights = 2
)

type externalSummaryKey struct {
	repositoryID, appID int64
	excludeNative       bool
	maxAge              time.Duration
	verificationAge     time.Duration
}

type externalSummaryEntry struct {
	value   ExternalCheckSummary
	expires time.Time
}

type externalSummaryFlightKey struct {
	scope      externalSummaryKey
	generation uint64
}

type externalSummaryFlight struct {
	generation uint64
	done       chan struct{}
	cancel     context.CancelFunc
	value      ExternalCheckSummary
	err        error
}

type externalSummaryCache struct {
	mu         sync.Mutex
	generation uint64
	entries    map[externalSummaryKey]externalSummaryEntry
	flights    map[externalSummaryFlightKey]*externalSummaryFlight
	changed    chan struct{}
	stopped    bool
}

func cloneExternalSummary(value ExternalCheckSummary) ExternalCheckSummary {
	if value.Current != nil {
		current := *value.Current
		value.Current = &current
	}
	if value.Active != nil {
		active := make([]ExternalActiveCheck, len(value.Active))
		copy(active, value.Active)
		for i := range active {
			if active[i].CurrentVerifiedAt != nil {
				stamp := *active[i].CurrentVerifiedAt
				active[i].CurrentVerifiedAt = &stamp
			}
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
	c.mu.Lock()
	minimumGeneration := c.generation
	c.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return ExternalCheckSummary{}, err
		}
		c.mu.Lock()
		if c.stopped {
			c.mu.Unlock()
			return ExternalCheckSummary{}, context.Canceled
		}
		if entry, ok := c.entries[key]; ok && time.Now().Before(entry.expires) {
			c.mu.Unlock()
			return cloneExternalSummary(entry.value), nil
		}
		// A caller never joins an older generation than it first observed.
		// Start a coalesced successor immediately if a slot is available;
		// the global cap bounds concurrent queries even across generations.
		var flight *externalSummaryFlight
		for flightKey, candidate := range c.flights {
			if flightKey.scope == key && flightKey.generation >= minimumGeneration &&
				(flight == nil || candidate.generation > flight.generation) {
				flight = candidate
			}
		}
		if flight == nil {
			if len(c.flights) >= externalSummaryMaxFlights {
				if c.changed == nil {
					c.changed = make(chan struct{})
				}
				changed := c.changed
				c.mu.Unlock()
				select {
				case <-ctx.Done():
					return ExternalCheckSummary{}, ctx.Err()
				case <-changed:
					continue
				}
			}
			if c.flights == nil {
				c.flights = make(map[externalSummaryFlightKey]*externalSummaryFlight)
			}
			queryCtx, cancel := context.WithTimeout(context.Background(), externalSummaryTimeout)
			flight = &externalSummaryFlight{generation: c.generation, done: make(chan struct{}), cancel: cancel}
			flightKey := externalSummaryFlightKey{scope: key, generation: c.generation}
			c.flights[flightKey] = flight
			go c.refresh(queryCtx, flightKey, flight, load)
		}
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ExternalCheckSummary{}, ctx.Err()
		case <-flight.done:
			if err := ctx.Err(); err != nil {
				return ExternalCheckSummary{}, err
			}
			return cloneExternalSummary(flight.value), flight.err
		}
	}
}

func (c *externalSummaryCache) refresh(ctx context.Context, key externalSummaryFlightKey, flight *externalSummaryFlight, load func(context.Context) (ExternalCheckSummary, error)) {
	defer flight.cancel()
	value, err := load(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	flight.value, flight.err = value, err
	if err == nil && !c.stopped && c.generation == key.generation {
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
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
	close(flight.done)
}

// stop cancels and joins all shared queries. Waiters cannot start a new
// generation after the database owner has initiated shutdown.
func (c *externalSummaryCache) stop() {
	c.mu.Lock()
	c.stopped = true
	flights := make([]*externalSummaryFlight, 0, len(c.flights))
	for _, flight := range c.flights {
		flight.cancel()
		flights = append(flights, flight)
	}
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
	c.mu.Unlock()
	for _, flight := range flights {
		<-flight.done
	}
}
