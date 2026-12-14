import { useCallback, useRef, useState } from 'react'
import type { MetricsResponse, MetricsUpdateEvent } from '../api/types'

interface Counts {
  running: number
  queued: number
  runningRuns: number | null
  queuedRuns: number | null
}

interface Observation extends Counts {
  epoch: string
  revision: number
}

interface RESTContext {
  observation: Observation | null
  streamGeneration: number
}

function validCount(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
}

function validEpoch(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0
}

function validRevision(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0
}

function readCounts(data: { running_jobs?: unknown; queued_jobs?: unknown; running_runs?: unknown; queued_runs?: unknown }): Counts | null {
  if (!validCount(data.running_jobs) || !validCount(data.queued_jobs)) return null
  // Legacy servers have no run counts; absence is not zero and must not
  // be inferred from the number of active jobs.
  if (data.running_runs !== undefined && !validCount(data.running_runs)) return null
  if (data.queued_runs !== undefined && !validCount(data.queued_runs)) return null
  return {
    running: data.running_jobs, queued: data.queued_jobs,
    runningRuns: data.running_runs ?? null, queuedRuns: data.queued_runs ?? null,
  }
}

export function useLiveJobCounts() {
  const [counts, setCounts] = useState<Counts | null>(null)
  const latest = useRef<Observation | null>(null)
  const pending = useRef<Observation | null>(null)
  // A provisional display has no authority to select the server epoch.
  // Retain its revision only to prevent regression within that epoch.
  const provisional = useRef<{ observation: Observation | null } | null>(null)
  const legacyMode = useRef(false)
  const streamStart = useRef<{ observation: Observation | null } | null>(null)
  const streamGeneration = useRef(0)
  const captureRESTContext = useCallback((): RESTContext => ({
    observation: latest.current,
    streamGeneration: streamGeneration.current,
  }), [])
  const beginStream = useCallback(() => {
    streamGeneration.current += 1
    // The first snapshot on a newly opened, active EventSource can
    // establish the server epoch without depending on chart availability.
    streamStart.current = { observation: latest.current }
    pending.current = null
  }, [])

  const display = useCallback((next: Counts) => {
    setCounts(previous => previous?.running === next.running && previous.queued === next.queued
      && previous.runningRuns === next.runningRuns && previous.queuedRuns === next.queuedRuns
      ? previous : {
        running: next.running, queued: next.queued,
        runningRuns: next.runningRuns, queuedRuns: next.queuedRuns,
      })
  }, [])

  const publish = useCallback((next: Observation) => {
    const seed = provisional.current?.observation
    const accepted = seed?.epoch === next.epoch && seed.revision > next.revision ? seed : next
    provisional.current = null
    latest.current = accepted
    legacyMode.current = false
    display(accepted)
  }, [display])

  const acceptSSE = useCallback((data: MetricsUpdateEvent) => {
    if (!data || !validEpoch(data.epoch) || !validRevision(data.revision)) return
    const values = readCounts(data)
    if (!values) return
    const next = { ...values, epoch: data.epoch, revision: data.revision }
    const previous = latest.current
    const opening = streamStart.current
    streamStart.current = null
    if (opening && previous?.epoch === opening.observation?.epoch &&
      (previous?.epoch !== next.epoch || legacyMode.current)) {
      pending.current = null
      publish(next)
      return
    }
    if (legacyMode.current || (previous && previous.epoch !== next.epoch)) {
      // Buffer the latest candidate without trusting its server identity
      // until a REST reconciliation establishes that epoch.
      if (pending.current?.epoch !== next.epoch || pending.current.revision < next.revision) pending.current = next
      return
    }
    if (previous && next.revision <= previous.revision) return
    publish(next)
  }, [publish])

  const acceptREST = useCallback((data: MetricsResponse, request: RESTContext) => {
    const values = readCounts(data.current_metrics ?? {})
    if (!values) return
    const previous = latest.current
    // A pre-reconnect request cannot establish a new epoch or legacy mode.
    // Once the stream's first observation has been handled, a newer
    // revision in the already accepted epoch is still safe to apply.
    if (request.streamGeneration !== streamGeneration.current) {
      if (streamStart.current === null && previous &&
          data.job_counts_epoch === previous.epoch &&
          validRevision(data.job_counts_revision) && data.job_counts_revision > previous.revision) {
        publish({ ...values, epoch: previous.epoch, revision: data.job_counts_revision })
      } else if (!previous && !legacyMode.current && !provisional.current) {
        // Seed blank cards without establishing an authoritative epoch.
        // If versioned, remember the revision for same-epoch ordering.
        if (validEpoch(data.job_counts_epoch) && validRevision(data.job_counts_revision)) {
          provisional.current = { observation: { ...values, epoch: data.job_counts_epoch, revision: data.job_counts_revision } }
        } else if (data.job_counts_epoch === undefined && data.job_counts_revision === undefined) {
          provisional.current = { observation: null }
        }
        if (provisional.current) display(values)
      }
      return
    }
    const observationAtStart = request.observation
    if (!validEpoch(data.job_counts_epoch) || !validRevision(data.job_counts_revision)) {
      // Both fields must be absent for a legacy response. A response from
      // before an intervening versioned observation may not reset ordering.
      if (data.job_counts_epoch !== undefined || data.job_counts_revision !== undefined || previous !== observationAtStart) return
      latest.current = null
      pending.current = null
      provisional.current = null
      // A delayed first count on the old stream must not undo rollback.
      // Only a subsequently opened stream may establish a versioned epoch.
      streamStart.current = null
      legacyMode.current = true
      display(values)
      return
    }
    let next = { ...values, epoch: data.job_counts_epoch, revision: data.job_counts_revision }
    if (previous?.epoch === next.epoch) {
      if (next.revision <= previous.revision) return
    } else if (previous?.epoch !== observationAtStart?.epoch) {
      return
    }
    if (pending.current?.epoch === next.epoch && pending.current.revision > next.revision) next = pending.current
    pending.current = null
    publish(next)
  }, [display, publish])

  return { counts, captureRESTContext, beginStream, acceptSSE, acceptREST }
}
