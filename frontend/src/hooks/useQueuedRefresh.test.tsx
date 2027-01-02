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

  it('coalesces invalidations received during a request into one trailing batch', async () => {
    let complete!: () => void
    const first = new Promise<void>(resolve => { complete = resolve })
    const load = vi.fn(async (_signal: AbortSignal) => {}).mockReturnValueOnce(first)
    const { rerender } = renderHook(({ refresh }) => useQueuedRefresh(true, load, refresh, true, 0), {
      initialProps: { refresh: 0 },
    })
    await act(async () => {})
    rerender({ refresh: 1 })
    rerender({ refresh: 2 })
    rerender({ refresh: 3 })
    expect(load).toHaveBeenCalledTimes(1)
    await act(async () => { complete() })
    expect(load).toHaveBeenCalledTimes(2)
  })

  it('refreshes native consumers on reconnect but not disconnect', async () => {
    const load = vi.fn(async (_signal: AbortSignal) => {})
    const { rerender } = renderHook(({ connected }) =>
      useQueuedRefresh(true, load, 0, connected, 0, { refreshOnDisconnect: false }),
      { initialProps: { connected: true } },
    )
    await act(async () => {})
    rerender({ connected: false })
    await act(async () => {})
    expect(load).toHaveBeenCalledTimes(1)
    rerender({ connected: true })
    await act(async () => {})
    expect(load).toHaveBeenCalledTimes(2)
  })

  it('queues one trailing batch on reconnect while native refresh is busy', async () => {
    let complete!: () => void
    const first = new Promise<void>(resolve => { complete = resolve })
    const load = vi.fn(async (_signal: AbortSignal) => {}).mockReturnValueOnce(first)
    const { rerender } = renderHook(({ connected }) =>
      useQueuedRefresh(true, load, 0, connected, 0, { refreshOnDisconnect: false }),
      { initialProps: { connected: true } },
    )
    rerender({ connected: false })
    rerender({ connected: true })
    expect(load).toHaveBeenCalledTimes(1)
    await act(async () => { complete() })
    expect(load).toHaveBeenCalledTimes(2)
  })
})
