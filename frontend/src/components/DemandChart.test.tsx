import { cleanup, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { MetricsResponse } from '../api/types'
import { DemandChart } from './DemandChart'

describe('chart loading and empty states', () => {
  afterEach(cleanup)

  it('only claims no samples after a successful empty response', () => {
    const onPeriodChange = vi.fn()
    const props = { period: 'hour' as const, onPeriodChange }
    const { rerender } = render(<DemandChart {...props} data={null} />)
    expect(screen.getByText('Loading chart…')).toBeInTheDocument()
    expect(screen.queryByText('No data available for this period')).not.toBeInTheDocument()
    rerender(<DemandChart {...props} data={null} failed />)
    expect(screen.getByText('Could not load chart')).toBeInTheDocument()
    expect(screen.queryByText('No data available for this period')).not.toBeInTheDocument()
    const empty: MetricsResponse = {
      current_metrics: {},
      time_series: {
        running_jobs: { status: 'success', data: { resultType: 'matrix', result: [] } },
        queued_jobs: { status: 'success', data: { resultType: 'matrix', result: [] } },
      },
    }
    rerender(<DemandChart {...props} data={empty} />)
    expect(screen.getByText('No data available for this period')).toBeInTheDocument()
  })
})
