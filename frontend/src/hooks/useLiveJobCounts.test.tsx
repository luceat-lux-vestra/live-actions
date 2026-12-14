import { act, cleanup, renderHook } from '@testing-library/react'
import { afterEach, describe, expect, it } from 'vitest'
import type { MetricsResponse } from '../api/types'
import { useLiveJobCounts } from './useLiveJobCounts'

const sse = (epoch: string, revision: number, running: number, queued = 0) =>
  ({ epoch, revision, running_jobs: running, queued_jobs: queued, timestamp: '' })
const rest = (epoch: string, revision: number, running: number, queued = 0): MetricsResponse => ({
  job_counts_epoch: epoch, job_counts_revision: revision,
  current_metrics: { running_jobs: running, queued_jobs: queued },
  time_series: {
    running_jobs: { status: 'success', data: { resultType: 'matrix', result: [] } },
    queued_jobs: { status: 'success', data: { resultType: 'matrix', result: [] } },
  },
})

describe('ordered live job counts', () => {
  afterEach(cleanup)

  it('rejects delayed REST and SSE snapshots in either direction', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.acceptREST(rest('a', 10, 1), null))
    const epoch = result.current.currentEpoch()
    act(() => result.current.acceptSSE(sse('a', 12, 3, 2)))
    act(() => result.current.acceptREST(rest('a', 11, 0), epoch))
    expect(result.current.counts).toEqual({ running: 3, queued: 2 })
    act(() => result.current.acceptREST(rest('a', 14, 0), epoch))
    act(() => result.current.acceptSSE(sse('a', 13, 9)))
    expect(result.current.counts).toEqual({ running: 0, queued: 0 })
  })

  it('resynchronizes a restarted server via REST and rejects the old epoch', () => {
    const { result } = renderHook(useLiveJobCounts)
    act(() => result.current.acceptSSE(sse('old', 90, 9)))
    const epoch = result.current.currentEpoch()
    act(() => result.current.acceptSSE(sse('new', 1, 0)))
    expect(result.current.counts?.running).toBe(9)
    act(() => result.current.acceptREST(rest('new', 2, 0), epoch))
    act(() => result.current.acceptSSE(sse('old', 91, 8)))
    act(() => result.current.acceptSSE(sse('new', 3, 1)))
    expect(result.current.counts?.running).toBe(1)
  })

  it('does not allow an older initial REST request to replace an intervening SSE epoch', () => {
    const { result } = renderHook(useLiveJobCounts)
    const epoch = result.current.currentEpoch()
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
})
