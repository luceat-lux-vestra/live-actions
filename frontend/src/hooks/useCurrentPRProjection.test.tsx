import { useLayoutEffect } from 'react'
import { act, cleanup, render, screen, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { currentFixture } from '../api/currentPR.fixture'
import { CurrentPROverview } from '../components/CurrentPROverview'
import { useCurrentPRProjection } from './useCurrentPRProjection'

const { getCurrentPRSummary } = vi.hoisted(() => ({ getCurrentPRSummary: vi.fn() }))
vi.mock('../api/client', () => ({ getCurrentPRSummary }))

describe('useCurrentPRProjection effect-time expiry', () => {
  afterEach(() => {
    cleanup()
    vi.resetAllMocks()
    vi.restoreAllMocks()
    vi.useRealTimers()
  })

  it.each([true, false])('commits render-to-effect expiry (both sources expired: %s)', async bothExpired => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] })
    vi.spyOn(performance, 'now').mockReturnValue(100)
    const initialWall = Date.now()
    const data = currentFixture()
    data.freshness_seconds = 2
    // Check runs expire after 1s; optionally make statuses 1s younger.
    if (!bothExpired) data.commit_statuses.oldest_sample = data.as_of
    getCurrentPRSummary.mockResolvedValue(data)
    let crossedBetweenRenderAndEffect = false

    function Harness() {
      const projection = useCurrentPRProjection(true, 0, true, '0', '0', false)
      useLayoutEffect(() => {
        if (!projection.current?.data.enabled || crossedBetweenRenderAndEffect) return
        // Layout effects run after the fresh rendering commit but before the
        // passive age observer installs timers or listeners. Advance wall
        // time alone, as after sleep with a suspended monotonic clock.
        const checks = screen.getByRole('region', { name: 'Current open-PR check runs' })
        expect(within(checks).getByText('Complete sampled scope')).toBeInTheDocument()
        expect(within(checks).getByRole('table')).toBeInTheDocument()
        vi.setSystemTime(initialWall + 1100)
        crossedBetweenRenderAndEffect = true
      }, [projection.current])
      return <>
        <CurrentPROverview source="checks" projection={projection} />
        <CurrentPROverview source="statuses" projection={projection} />
      </>
    }

    const { rerender } = render(<Harness />)
    await act(async () => { await Promise.resolve() })
    expect(crossedBetweenRenderAndEffect).toBe(true)
    const checks = screen.getByRole('region', { name: 'Current open-PR check runs' })
    const statuses = screen.getByRole('region', { name: 'Current open-PR commit statuses' })
    const expired = 'Sample expired — current counts unknown'
    expect(within(checks).getByText(expired)).toBeInTheDocument()
    expect(within(checks).queryByRole('table')).not.toBeInTheDocument()
    if (bothExpired) {
      expect(within(statuses).getByText(expired)).toBeInTheDocument()
      expect(within(statuses).queryByRole('table')).not.toBeInTheDocument()
    } else {
      expect(within(statuses).getByText('Complete sampled scope')).toBeInTheDocument()
      expect(within(statuses).getByRole('table')).toBeInTheDocument()
    }
    // A later wall rollback cannot revive the just-committed expired sample.
    vi.setSystemTime(initialWall - 1000)
    rerender(<Harness />)
    expect(within(checks).getByText(expired)).toBeInTheDocument()
    if (!bothExpired) {
      // Remaining observer still expires the younger sample.
      vi.setSystemTime(initialWall + 3100)
      await act(async () => {
        vi.advanceTimersByTime(1000)
        await Promise.resolve()
      })
      expect(within(statuses).getByText(expired)).toBeInTheDocument()
      expect(within(statuses).queryByRole('table')).not.toBeInTheDocument()
    }
    expect(getCurrentPRSummary).toHaveBeenCalledTimes(1)
  })
})
