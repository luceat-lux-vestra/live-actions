import { StrictMode } from 'react'
import { act, cleanup, renderHook, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { Period } from '../api/types'
import { useScopedAnalytics } from './useScopedAnalytics'

const deferred = <T,>() => {
  let resolve!: (value: T) => void
  let reject!: (reason: Error) => void
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no })
  return { promise, resolve, reject }
}

describe('useScopedAnalytics generation', () => {
  afterEach(() => { cleanup(); vi.useRealTimers() })

  it('does not revive the previous error after a scope cycle', async () => {
    const pendingB = deferred<number>()
    const pendingA = deferred<number>()
    const fetchData = vi.fn().mockRejectedValueOnce(new Error('A failed'))
      .mockReturnValueOnce(pendingB.promise).mockReturnValueOnce(pendingA.promise)
    const { result, rerender } = renderHook(({ repo }) => useScopedAnalytics(true, repo, 'day', fetchData), {
      initialProps: { repo: 'owner/a' },
    })
    await waitFor(() => expect(result.current.error).toBe(true))
    rerender({ repo: 'owner/b' })
    expect(result.current).toEqual({ data: null, error: false })
    rerender({ repo: 'owner/a' })
    expect(result.current).toEqual({ data: null, error: false })
    await act(async () => { pendingB.reject(new Error('obsolete B')) })
    expect(result.current).toEqual({ data: null, error: false })
    await act(async () => { pendingA.resolve(42) })
    expect(result.current).toEqual({ data: 42, error: false })
  })

  it('starts a new loading generation after readiness toggles under StrictMode', async () => {
    const requests: ReturnType<typeof deferred<number>>[] = []
    const signals: (AbortSignal | undefined)[] = []
    const fetchData = vi.fn((_period, _repo, signal?: AbortSignal) => {
      const request = deferred<number>()
      requests.push(request)
      signals.push(signal)
      return request.promise
    })
    const { result, rerender } = renderHook(({ ready }) => useScopedAnalytics(ready, 'owner/a', 'day', fetchData), {
      initialProps: { ready: true }, wrapper: StrictMode,
    })
    expect(requests).toHaveLength(2)
    expect(signals[0]?.aborted).toBe(true)
    await act(async () => { requests[1].resolve(11) })
    expect(result.current).toEqual({ data: 11, error: false })
    rerender({ ready: false })
    expect(signals[1]?.aborted).toBe(true)
    expect(result.current).toEqual({ data: null, error: false })
    rerender({ ready: true })
    expect(requests).toHaveLength(3)
    expect(result.current).toEqual({ data: null, error: false })
    await act(async () => { requests[0].resolve(99) })
    expect(result.current).toEqual({ data: null, error: false })
    await act(async () => { requests[2].resolve(22) })
    expect(result.current).toEqual({ data: 22, error: false })
  })

  it('does not revive data after successive refresh and period failures', async () => {
    vi.useFakeTimers()
    const pendingDay = deferred<number>()
    const fetchData = vi.fn().mockResolvedValueOnce(11)
      .mockRejectedValueOnce(new Error('day refresh failed'))
      .mockRejectedValueOnce(new Error('week failed'))
      .mockReturnValueOnce(pendingDay.promise)
    const { result, rerender } = renderHook(({ period }) => useScopedAnalytics(true, 'owner/a', period, fetchData), {
      initialProps: { period: 'day' as Period },
    })
    await act(async () => {})
    expect(result.current).toEqual({ data: 11, error: false })
    await act(async () => { vi.advanceTimersByTime(30_000) })
    expect(result.current).toEqual({ data: null, error: true })
    rerender({ period: 'week' })
    await act(async () => {})
    expect(result.current).toEqual({ data: null, error: true })
    rerender({ period: 'day' })
    expect(result.current).toEqual({ data: null, error: false })
    await act(async () => { pendingDay.resolve(22) })
    expect(result.current).toEqual({ data: 22, error: false })
  })

  it('keeps the loaded result during a same-generation periodic refresh', async () => {
    vi.useFakeTimers()
    const pending = deferred<number>()
    const fetchData = vi.fn().mockResolvedValueOnce(11).mockReturnValueOnce(pending.promise)
    const { result } = renderHook(() => useScopedAnalytics(true, 'owner/a', 'day', fetchData))
    await act(async () => {})
    expect(result.current).toEqual({ data: 11, error: false })
    await act(async () => { vi.advanceTimersByTime(30_000) })
    expect(fetchData).toHaveBeenCalledTimes(2)
    expect(result.current).toEqual({ data: 11, error: false })
    await act(async () => { pending.resolve(22) })
    expect(result.current).toEqual({ data: 22, error: false })
  })
})
