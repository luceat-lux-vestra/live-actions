import { useCallback, useRef, useState } from 'react'
import type { MetricsResponse, MetricsUpdateEvent } from '../api/types'

interface Counts {
  running: number
  queued: number
}

interface Observation extends Counts {
  epoch: string
  revision: number
}

function validCounts(running: unknown, queued: unknown): running is number {
  return typeof running === 'number' && Number.isSafeInteger(running) && running >= 0
    && typeof queued === 'number' && Number.isSafeInteger(queued) && queued >= 0
}

function validVersion(epoch: unknown, revision: unknown): boolean {
  return typeof epoch === 'string' && epoch.length > 0
    && typeof revision === 'number' && Number.isSafeInteger(revision) && revision > 0
}

export function useLiveJobCounts() {
  const [counts, setCounts] = useState<Counts | null>(null)
  const latest = useRef<Observation | null>(null)
  const currentEpoch = useCallback(() => latest.current?.epoch ?? null, [])

  const display = useCallback((running: number, queued: number) => {
    setCounts(previous => previous?.running === running && previous.queued === queued
      ? previous : { running, queued })
  }, [])

  const accept = useCallback((next: Observation, source: 'sse' | 'rest', epochAtStart: string | null) => {
    const previous = latest.current
    if (previous) {
      if (next.epoch === previous.epoch) {
        if (next.revision <= previous.revision) return
      } else {
        // A new server epoch must be established by a fresh REST request.
        // Do not let a delayed response from a request started before an
        // intervening SSE seed replace that seed's server identity.
        if (source === 'sse' || previous.epoch !== epochAtStart) return
      }
    }
    latest.current = next
    display(next.running, next.queued)
  }, [display])

  const acceptSSE = useCallback((data: MetricsUpdateEvent) => {
    if (!data || !validCounts(data.running_jobs, data.queued_jobs)
      || !validVersion(data.epoch, data.revision)) return
    accept({
      running: data.running_jobs, queued: data.queued_jobs,
      epoch: data.epoch!, revision: data.revision!,
    }, 'sse', null)
  }, [accept])

  const acceptREST = useCallback((data: MetricsResponse, epochAtStart: string | null) => {
    const running = data.current_metrics?.running_jobs
    const queued = data.current_metrics?.queued_jobs
    if (!validCounts(running, queued)) return
    if (!validVersion(data.job_counts_epoch, data.job_counts_revision)) {
      // Compatibility with an older server: accept REST only until a
      // versioned snapshot has established an ordering barrier.
      if (!latest.current) display(running, queued)
      return
    }
    accept({
      running, queued, epoch: data.job_counts_epoch!, revision: data.job_counts_revision!,
    }, 'rest', epochAtStart)
  }, [accept, display])

  return { counts, currentEpoch, acceptSSE, acceptREST }
}
