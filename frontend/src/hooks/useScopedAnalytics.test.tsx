import { StrictMode } from 'react'
import { act, cleanup, renderHook, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { Period } from '../api/types'
import { HttpError } from '../api/requestError'
import { useScopedAnalytics } from './useScopedAnalytics'

const deferred = <T,>() => {
  let resolve!: (value: T) => void
  let reject!: (reason: Error) => void
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no })
  return { promise, resolve, reject }
}

const resolveInAct = async <T,>(request: ReturnType<typeof deferred<T>>, value: T) => {
  await act(async () => {
    request.resolve(value)
    await request.promise
  })
}

const advanceRefresh = async () => {
  await act(async () => { await vi.advanceTimersByTimeAsync(30_000) })
}

describe('useScopedAnalytics generation', () => {
  afterEach(() => { cleanup(); vi.useRealTimers() })

  it('does not revive the previous error after a scope cycle', async () => {
    const pendingB = deferred<number>()
    const pendingA = deferred<number>()
    const fetchData = vi.fn().mockRejectedValueOnce(new HttpError(503, 'secret A failed'))
      .mockReturnValueOnce(pendingB.promise).mockReturnValueOnce(pendingA.promise)
    const { result, rerender } = renderHook(({ repo }) => useScopedAnalytics(true, repo, 'day', fetchData), {
      initialProps: { repo: 'owner/a' },
    })
    await waitFor(() => expect(result.current).toEqual({ data: null, error: true, errorReason: 'HTTP 503' }))
    rerender({ repo: 'owner/b' })
    expect(result.current).toEqual({ data: null, error: false, errorReason: null })
    rerender({ repo: 'owner/a' })
    expect(result.current).toEqual({ data: null, error: false, errorReason: null })
    await act(async () => {
      pendingB.reject(new TypeError('obsolete B'))
      await expect(pendingB.promise).rejects.toThrow('obsolete B')
    })
    expect(result.current).toEqual({ data: null, error: false, errorReason: null })
    await resolveInAct(pendingA, 42)
    expect(result.current).toEqual({ data: 42, error: false, errorReason: null })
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
    await resolveInAct(requests[1], 11)
    expect(result.current).toEqual({ data: 11, error: false, errorReason: null })
    rerender({ ready: false })
    expect(signals[1]?.aborted).toBe(true)
    expect(result.current).toEqual({ data: null, error: false, errorReason: null })
    rerender({ ready: true })
    expect(requests).toHaveLength(3)
    expect(result.current).toEqual({ data: null, error: false, errorReason: null })
    await resolveInAct(requests[0], 99)
    expect(result.current).toEqual({ data: null, error: false, errorReason: null })
    await resolveInAct(requests[2], 22)
    expect(result.current).toEqual({ data: 22, error: false, errorReason: null })
  })

  it('does not revive data after successive refresh and period failures', async () => {
    vi.useFakeTimers()
    const pendingDay = deferred<number>()
    const fetchData = vi.fn().mockResolvedValueOnce(11)
      .mockRejectedValueOnce(new DOMException('day refresh failed','TimeoutError'))
      .mockRejectedValueOnce(new SyntaxError('week failed'))
      .mockReturnValueOnce(pendingDay.promise)
    const { result, rerender } = renderHook(({ period }) => useScopedAnalytics(true, 'owner/a', period, fetchData), {
      initialProps: { period: 'day' as Period },
    })
    await act(async () => { await fetchData.mock.results[0].value })
    expect(result.current).toEqual({ data: 11, error: false, errorReason: null })
    await advanceRefresh()
    expect(result.current).toEqual({ data: null, error: true, errorReason: 'Request timed out' })
    rerender({ period: 'week' })
    await act(async () => { await expect(fetchData.mock.results[2].value).rejects.toThrow('week failed') })
    expect(result.current).toEqual({ data: null, error: true, errorReason: 'Invalid JSON response' })
    rerender({ period: 'day' })
    expect(result.current).toEqual({ data: null, error: false, errorReason: null })
    await resolveInAct(pendingDay, 22)
    expect(result.current).toEqual({ data: 22, error: false, errorReason: null })
  })

  it('clears the diagnostic after a successful same-scope retry', async () => {
    vi.useFakeTimers()
    const fetchData = vi.fn().mockRejectedValueOnce(new SyntaxError('bad JSON')).mockResolvedValueOnce(42)
    const { result } = renderHook(() => useScopedAnalytics(true, 'owner/a', 'day', fetchData))
    await act(async () => { await expect(fetchData.mock.results[0].value).rejects.toThrow('bad JSON') })
    expect(result.current).toEqual({ data: null, error: true, errorReason: 'Invalid JSON response' })
    await advanceRefresh()
    expect(result.current).toEqual({ data: 42, error: false, errorReason: null })
  })

  it('keeps the loaded result during a same-generation periodic refresh', async () => {
    vi.useFakeTimers()
    const pending = deferred<number>()
    const fetchData = vi.fn().mockResolvedValueOnce(11).mockReturnValueOnce(pending.promise)
    const { result } = renderHook(() => useScopedAnalytics(true, 'owner/a', 'day', fetchData))
    await act(async () => { await fetchData.mock.results[0].value })
    expect(result.current).toEqual({ data: 11, error: false, errorReason: null })
    await advanceRefresh()
    expect(fetchData).toHaveBeenCalledTimes(2)
    expect(result.current).toEqual({ data: 11, error: false, errorReason: null })
    await resolveInAct(pending, 22)
    expect(result.current).toEqual({ data: 22, error: false, errorReason: null })
  })
})
