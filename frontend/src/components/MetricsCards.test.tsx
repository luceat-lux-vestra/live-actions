import { cleanup, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it } from 'vitest'
import { MetricsCards } from './MetricsCards'

describe('run and job count cards', () => {
  afterEach(cleanup)
  const aggregates = { avgQueueTime: null, avgRunTime: null, peakDemand: null }

  it('renders actual run counts alongside job counts, including zero and singular', () => {
    const { rerender } = render(<MetricsCards running={12} queued={8} runningRuns={6} queuedRuns={3} {...aggregates} />)
    expect(screen.getByText('Running').parentElement).toHaveTextContent('6 (12 jobs)')
    expect(screen.getByText('Queued').parentElement).toHaveTextContent('3 (8 jobs)')
    rerender(<MetricsCards running={1} queued={0} runningRuns={1} queuedRuns={0} {...aggregates} />)
    expect(screen.getByText('Running').parentElement).toHaveTextContent('1 (1 job)')
    expect(screen.getByText('Queued').parentElement).toHaveTextContent('0 (0 jobs)')
  })

  it('never invents a run count when a legacy server only supplies jobs', () => {
    render(<MetricsCards running={12} queued={0} runningRuns={null} queuedRuns={null} {...aggregates} />)
    expect(screen.getByText('Running').parentElement).toHaveTextContent('— (12 jobs)')
  })
})
