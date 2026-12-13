import { act, cleanup, renderHook } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { useQueuedRefresh } from './useQueuedRefresh'

describe('useQueuedRefresh fallback', () => {
  afterEach(() => {
    cleanup()
    vi.useRealTimers()
  })

  it('restarts the idle fallback after a live refresh', async () => {
    vi.useFakeTimers()
    const load = vi.fn(async (_signal: AbortSignal) => {})
    const { rerender } = renderHook(({ refresh }) => useQueuedRefresh(true, load, refresh, true, 0), {
      initialProps: { refresh: 0 },
    })
    await act(async () => {})
    expect(load).toHaveBeenCalledTimes(1)
    await act(async () => { await vi.advanceTimersByTimeAsync(20_000) })
    rerender({ refresh: 1 })
    await act(async () => {})
    expect(load).toHaveBeenCalledTimes(2)
    await act(async () => { await vi.advanceTimersByTimeAsync(10_000) })
    expect(load).toHaveBeenCalledTimes(2)
    await act(async () => { await vi.advanceTimersByTimeAsync(20_000) })
    expect(load).toHaveBeenCalledTimes(3)
  })
})
