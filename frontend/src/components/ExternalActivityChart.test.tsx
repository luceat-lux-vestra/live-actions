import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { ExternalActivityChart } from './ExternalActivityChart'

const { getExternalCheckHistory } = vi.hoisted(() => ({ getExternalCheckHistory: vi.fn() }))
vi.mock('../api/client', () => ({ getExternalCheckHistory }))
vi.mock('recharts', () => ({
  ResponsiveContainer: () => null, Bar: () => null, BarChart: () => null,
  CartesianGrid: () => null, Tooltip: () => null, XAxis: () => null, YAxis: () => null,
}))

const props = { ready: true, refreshSignal: 0, connected: true, repositoryId: '0', appId: '0', includeNative: false }
const empty = { from: '2026-12-12T00:00:00Z', until: '2026-12-13T00:00:00Z', bucket_seconds: 3600,
  completed: 0, failed: 0, duration_samples: 0, avg_duration_seconds: null, points: [] }

describe('ExternalActivityChart', () => {
  afterEach(() => {
    cleanup()
    vi.resetAllMocks()
  })

  it('queries the selected period and scope without substituting unknown duration', async () => {
    getExternalCheckHistory.mockResolvedValue(empty)
    const { rerender } = render(<ExternalActivityChart {...props} />)
    expect(await screen.findByText('No dated completion evidence for this period.')).toBeInTheDocument()
    expect(screen.getByText('0 valid samples')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '1h' }))
    await waitFor(() => expect(getExternalCheckHistory).toHaveBeenLastCalledWith('0', '0', false, 'hour', expect.any(AbortSignal)))
    rerender(<ExternalActivityChart {...props} appId="88" />)
    await waitFor(() => expect(getExternalCheckHistory).toHaveBeenLastCalledWith('0', '88', false, 'hour', expect.any(AbortSignal)))
  })

  it('provides a text alternative for individual time buckets', async () => {
    getExternalCheckHistory.mockResolvedValue({ ...empty, completed: 8, failed: 2,
      points: [{ timestamp: 1797033600, completed: 8, failed: 2 }] })
    render(<ExternalActivityChart {...props} />)
    fireEvent.click(await screen.findByText('View completion counts by time bucket'))
    const table = screen.getByRole('table', { name: 'Completion and failure counts by time bucket' })
    expect(within(table).getByRole('cell', { name: '8' })).toBeInTheDocument()
    expect(within(table).getByRole('cell', { name: '2' })).toBeInTheDocument()
  })

  it('keeps a same-window last result on failure and does not leak it across scopes', async () => {
    getExternalCheckHistory.mockResolvedValueOnce({ ...empty, completed: 10, failed: 2, duration_samples: 4, avg_duration_seconds: 120 })
    const { rerender } = render(<ExternalActivityChart {...props} />)
    expect(await screen.findByText('2m')).toBeInTheDocument()
    getExternalCheckHistory.mockRejectedValueOnce(new Error('unavailable'))
    rerender(<ExternalActivityChart {...props} refreshSignal={1} />)
    expect(await screen.findByText(/Showing last successful result/)).toBeInTheDocument()
    expect(screen.getByText('2m')).toBeInTheDocument()
    getExternalCheckHistory.mockRejectedValueOnce(new Error('unavailable'))
    rerender(<ExternalActivityChart {...props} refreshSignal={1} appId="88" />)
    expect(await screen.findByText(/History unavailable/)).toBeInTheDocument()
    expect(screen.queryByText('2m')).not.toBeInTheDocument()
  })
})
