import { act, cleanup, renderHook } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { useClientClockLabel } from './useClientClock'

describe('shared client clock', () => {
  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
    vi.useRealTimers()
  })

  it('shares a single timer, pauses when hidden and catches up on visibility', () => {
    vi.useFakeTimers()
    vi.setSystemTime(10_000)
    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(false)
    const label = (now: number) => String(Math.floor(now / 1_000))
    const first = renderHook(() => useClientClockLabel(label, true))
    const second = renderHook(() => useClientClockLabel(label, true))
    expect(vi.getTimerCount()).toBe(1)
    expect(first.result.current).toBe('10')
    act(() => { vi.advanceTimersByTime(1_000) })
    expect(first.result.current).toBe('11')
    expect(second.result.current).toBe('11')
    hidden.mockReturnValue(true)
    act(() => { document.dispatchEvent(new Event('visibilitychange')) })
    expect(vi.getTimerCount()).toBe(0)
    act(() => { vi.advanceTimersByTime(5_000) })
    expect(first.result.current).toBe('11')
    hidden.mockReturnValue(false)
    act(() => { document.dispatchEvent(new Event('visibilitychange')) })
    expect(first.result.current).toBe('16')
    expect(second.result.current).toBe('16')
    first.unmount()
    expect(vi.getTimerCount()).toBe(1)
    second.unmount()
    expect(vi.getTimerCount()).toBe(0)
  })

  it('unsubscribes when the label becomes static', () => {
    vi.useFakeTimers()
    vi.spyOn(document, 'hidden', 'get').mockReturnValue(false)
    const { result, rerender } = renderHook(({ live }) =>
      useClientClockLabel(now => live ? String(now) : 'done', live),
      { initialProps: { live: true } },
    )
    expect(vi.getTimerCount()).toBe(1)
    rerender({ live: false })
    expect(result.current).toBe('done')
    expect(vi.getTimerCount()).toBe(0)
  })
})
