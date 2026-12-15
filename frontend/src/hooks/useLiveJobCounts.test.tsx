import { act, cleanup, renderHook } from '@testing-library/react'
import { afterEach, describe, expect, it } from 'vitest'
import type { MetricsResponse } from '../api/types'
import { useLiveJobCounts } from './useLiveJobCounts'

const sse = (epoch: string, revision: number, running: number, queued = 0) =>
  ({ epoch, revision, running_jobs: running, queued_jobs: queued, timestamp: '' })
const legacyREST = (running: number, queued = 0): MetricsResponse => ({
  current_metrics: { running_jobs: running, queued_jobs: queued },
  time_series: {
    running_jobs: { status: 'success', data: { resultType: 'matrix', result: [] } },
    queued_jobs: { status: 'success', data: { resultType: 'matrix', result: [] } },
  },
})
const rest = (epoch: string, revision: number, running: number, queued = 0,
  runningRuns = 0, queuedRuns = 0): MetricsResponse => ({
  ...legacyREST(running, queued),
  job_counts_epoch: epoch, job_counts_revision: revision,
  current_metrics: {
    running_jobs: running, queued_jobs: queued,
    running_runs: runningRuns, queued_runs: queuedRuns,
  },
})

describe('ordered live job counts', () => {
  afterEach(cleanup)

  it('rejects delayed REST and SSE snapshots in either direction', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.acceptREST(rest('a', 10, 8, 5, 3, 2), result.current.captureRESTContext()))
    expect(result.current.counts).toEqual({ running: 8, queued: 5, runningRuns: 3, queuedRuns: 2 })
    const epoch = result.current.captureRESTContext()
    act(() => result.current.acceptSSE({ ...sse('a', 12, 9, 6), running_runs: 4, queued_runs: 3 }))
    act(() => result.current.acceptREST(rest('a', 11, 0), epoch))
    expect(result.current.counts).toEqual({ running: 9, queued: 6, runningRuns: 4, queuedRuns: 3 })
    act(() => result.current.acceptREST(rest('a', 14, 7, 4, 2, 1), epoch))
    expect(result.current.counts).toEqual({ running: 7, queued: 4, runningRuns: 2, queuedRuns: 1 })
    act(() => result.current.acceptSSE({ ...sse('a', 13, 9, 6), running_runs: 4, queued_runs: 3 }))
    expect(result.current.counts).toEqual({ running: 7, queued: 4, runningRuns: 2, queuedRuns: 1 })
  })

  it('resynchronizes a restarted server via REST and rejects the old epoch', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.acceptSSE(sse('old', 90, 9)))
    const epoch = result.current.captureRESTContext()
    act(() => result.current.acceptSSE(sse('new', 1, 0)))
    expect(result.current.counts?.running).toBe(9)
    act(() => result.current.acceptREST(rest('new', 2, 0), epoch))
    act(() => result.current.acceptSSE(sse('old', 91, 8)))
    act(() => result.current.acceptSSE(sse('new', 3, 1)))
    expect(result.current.counts?.running).toBe(1)
  })

  it('does not allow an older initial REST request to replace an intervening SSE epoch', () => {
    const { result } = renderHook(useLiveJobCounts)
    const epoch = result.current.captureRESTContext()
    act(() => result.current.acceptSSE(sse('new', 1, 2)))
    act(() => result.current.acceptREST(rest('old', 99, 9), epoch))
    expect(result.current.counts?.running).toBe(2)
  })

  it('advances the ordering barrier without replacing unchanged displayed counts', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.acceptSSE(sse('a', 1, 2)))
    const previous = result.current.counts
    act(() => result.current.acceptSSE(sse('a', 3, 2)))
    act(() => result.current.acceptSSE(sse('a', 2, 9)))
    expect(result.current.counts).toBe(previous)
  })

  it('publishes the latest buffered run and job counts after REST confirms a restart', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.acceptSSE(sse('old', 90, 9)))
    const observation = result.current.captureRESTContext()
    act(() => result.current.acceptSSE({ ...sse('new', 3, 12, 8), running_runs: 6, queued_runs: 3 }))
    act(() => result.current.acceptSSE(sse('new', 2, 9)))
    act(() => result.current.acceptREST(rest('new', 1, 2), observation))
    expect(result.current.counts).toEqual({ running: 12, queued: 8, runningRuns: 6, queuedRuns: 3 })
    act(() => result.current.acceptSSE({ ...sse('new', 4, 12, 8), running_runs: 5, queued_runs: 2 }))
    expect(result.current.counts).toEqual({ running: 12, queued: 8, runningRuns: 5, queuedRuns: 2 })
  })

  it('recovers legacy REST after rollback without accepting an older in-flight result', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.acceptSSE(sse('a', 1, 3)))
    const earlier = result.current.captureRESTContext()
    const legacy = legacyREST(0)
    act(() => result.current.acceptSSE(sse('a', 2, 4)))
    act(() => result.current.acceptREST(legacy, earlier))
    expect(result.current.counts?.running).toBe(4)
    const fresh = result.current.captureRESTContext()
    act(() => result.current.acceptREST(legacy, fresh))
    expect(result.current.counts).toEqual({ running: 0, queued: 0, runningRuns: null, queuedRuns: null })
    act(() => result.current.acceptSSE(sse('a', 3, 9)))
    expect(result.current.counts?.running).toBe(0)
    act(() => result.current.acceptREST(rest('b', 1, 2), result.current.captureRESTContext()))
    expect(result.current.counts?.running).toBe(2)
  })

  it('adopts a restarted server on the new active stream even if chart REST fails', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.acceptSSE(sse('old', 90, 9)))
    const before = result.current.captureRESTContext()
    act(() => result.current.beginStream())
    act(() => result.current.acceptREST(rest('old', 91, 8), before))
    expect(result.current.counts?.running).toBe(8)
    act(() => result.current.acceptSSE(sse('new', 1, 0)))
    expect(result.current.counts?.running).toBe(0)
    act(() => result.current.acceptREST(rest('old', 92, 8), before))
    act(() => result.current.acceptSSE(sse('old', 92, 7)))
    expect(result.current.counts?.running).toBe(0)
    act(() => result.current.acceptSSE(sse('new', 2, 1)))
    expect(result.current.counts?.running).toBe(1)
  })

  it('does not let a stream opened before a new REST epoch restore the old epoch', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.acceptSSE(sse('old', 90, 9)))
    act(() => result.current.beginStream())
    const afterOpen = result.current.captureRESTContext()
    act(() => result.current.acceptREST(rest('new', 1, 0), afterOpen))
    act(() => result.current.acceptSSE(sse('old', 91, 8)))
    expect(result.current.counts?.running).toBe(0)
  })

  it('uses a delayed initial REST count only as provisional display before the first active stream snapshot', () => {
    const { result } = renderHook(useLiveJobCounts)
    const initial = result.current.captureRESTContext()
    act(() => result.current.beginStream())
    act(() => result.current.acceptREST(rest('old', 99, 9), initial))
    expect(result.current.counts?.running).toBe(9)
    expect(result.current.captureRESTContext().observation).toBeNull()
    act(() => result.current.acceptREST(rest('old', 100, 10), initial))
    expect(result.current.counts?.running).toBe(9)
    act(() => result.current.acceptSSE(sse('new', 1, 0)))
    act(() => result.current.acceptSSE(sse('new', 2, 2)))
    expect(result.current.counts?.running).toBe(2)
  })

  it('rejects a pre-stream legacy response and accepts a fresh legacy fallback', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.acceptSSE(sse('old', 90, 9)))
    const before = result.current.captureRESTContext()
    const legacy = legacyREST(0)
    act(() => result.current.beginStream())
    act(() => result.current.acceptREST(legacy, before))
    expect(result.current.counts?.running).toBe(9)
    act(() => result.current.acceptREST(legacy, result.current.captureRESTContext()))
    expect(result.current.counts?.running).toBe(0)
  })

  it('does not let a delayed first stream snapshot undo a fresh legacy reconciliation', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.beginStream())
    const legacy = legacyREST(0)
    act(() => result.current.acceptREST(legacy, result.current.captureRESTContext()))
    act(() => result.current.acceptSSE(sse('old', 90, 3)))
    act(() => result.current.acceptSSE(sse('old', 91, 4)))
    expect(result.current.counts?.running).toBe(0)
    act(() => result.current.beginStream())
    act(() => result.current.acceptSSE(sse('new', 1, 2)))
    expect(result.current.counts?.running).toBe(2)
  })

  it('accepts a newer revision from a pre-reconnect request only in the accepted epoch', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.acceptSSE(sse('a', 1, 1)))
    const before = result.current.captureRESTContext()
    act(() => result.current.beginStream())
    act(() => result.current.acceptREST(rest('a', 4, 4), before))
    expect(result.current.counts?.running).toBe(4)
    act(() => result.current.acceptSSE(sse('a', 2, 2)))
    expect(result.current.counts?.running).toBe(4)
    act(() => result.current.acceptREST(rest('a', 4, 4), before))
    act(() => result.current.acceptREST(rest('a', 3, 3), before))
    act(() => result.current.acceptREST(rest('old', 90, 9), before))
    expect(result.current.counts?.running).toBe(4)
  })

  it('seeds blank cards from a legacy initial response without granting it stream authority', () => {
    const { result } = renderHook(useLiveJobCounts)
    const initial = result.current.captureRESTContext()
    const legacy = legacyREST(3)
    act(() => result.current.beginStream())
    act(() => result.current.acceptREST(legacy, initial))
    expect(result.current.counts?.running).toBe(3)
    expect(result.current.captureRESTContext().observation).toBeNull()
    act(() => result.current.acceptSSE(sse('new', 1, 0)))
    act(() => result.current.acceptREST(legacy, initial))
    expect(result.current.counts?.running).toBe(0)
  })

  it('preserves a newer provisional revision when the first stream confirms the same epoch', () => {
    const { result } = renderHook(useLiveJobCounts)
    const initial = result.current.captureRESTContext()
    act(() => result.current.beginStream())
    act(() => result.current.acceptREST(rest('a', 12, 2, 1), initial))
    expect(result.current.captureRESTContext().observation).toBeNull()
    act(() => result.current.acceptSSE(sse('a', 11, 1)))
    expect(result.current.counts).toMatchObject({ running: 2, queued: 1 })
    expect(result.current.captureRESTContext().observation?.revision).toBe(12)
    act(() => result.current.acceptSSE(sse('a', 13, 0)))
    expect(result.current.counts?.running).toBe(0)
  })

  it('preserves a newer provisional revision when current-generation REST confirms the same epoch', () => {
    const { result } = renderHook(useLiveJobCounts)
    const initial = result.current.captureRESTContext()
    act(() => result.current.beginStream())
    act(() => result.current.acceptREST(rest('a', 12, 2), initial))
    act(() => result.current.acceptREST(rest('a', 11, 1), result.current.captureRESTContext()))
    expect(result.current.counts?.running).toBe(2)
    act(() => result.current.acceptSSE(sse('a', 13, 0)))
    expect(result.current.counts?.running).toBe(0)
  })

  it('clears the provisional observation when legacy REST is confirmed', () => {
    const { result } = renderHook(useLiveJobCounts)
    const initial = result.current.captureRESTContext()
    act(() => result.current.beginStream())
    act(() => result.current.acceptREST(rest('a', 12, 2), initial))
    const legacy = legacyREST(0)
    act(() => result.current.acceptREST(legacy, result.current.captureRESTContext()))
    expect(result.current.counts?.running).toBe(0)
    act(() => result.current.beginStream())
    act(() => result.current.acceptSSE(sse('a', 13, 3)))
    expect(result.current.counts?.running).toBe(3)
  })
})
