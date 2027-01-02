import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import App from './App'

const { getRepositories, getMetrics, initCsrf, useSSE, getCheckRunOptions, getCheckRunStates, getCommitStatusStates, getExternalCheckSummary, getCurrentPRSummary } = vi.hoisted(() => ({
  getRepositories: vi.fn(),
  getMetrics: vi.fn(),
  initCsrf: vi.fn(),
  useSSE: vi.fn(),
  getCheckRunOptions: vi.fn(),
  getCheckRunStates: vi.fn(),
  getCommitStatusStates: vi.fn(),
  getExternalCheckSummary: vi.fn(),
  getCurrentPRSummary: vi.fn(),
}))

vi.mock('./api/client', () => ({ getRepositories, getMetrics, initCsrf, getCheckRunOptions, getCheckRunStates, getCommitStatusStates, getExternalCheckSummary, getCurrentPRSummary }))
vi.mock('./hooks/useSSE', () => ({ useSSE }))
vi.mock('./components/Sidebar', () => ({
  Sidebar: ({ onNavigate }: { onNavigate: (page: 'dashboard' | 'external-checks' | 'failures' | 'labels') => void }) =>
    <nav>
      <button onClick={() => onNavigate('dashboard')}>Navigate Dashboard</button>
      <button onClick={() => onNavigate('external-checks')}>Navigate External Dashboard</button>
      <button onClick={() => onNavigate('failures')}>Navigate Failures</button>
      <button onClick={() => onNavigate('labels')}>Navigate Labels</button>
    </nav>,
}))
vi.mock('./components/MetricsCards', () => ({
  MetricsCards: ({ running, queued, runningRuns, queuedRuns }: {
    running: number | null; queued: number | null; runningRuns: number | null; queuedRuns: number | null
  }) => <><span data-testid="job-counts">{running}:{queued}</span><span data-testid="run-counts">{runningRuns}:{queuedRuns}</span></>,
}))
vi.mock('./components/DemandChart', () => ({
  DemandChart: ({ onPeriodChange }: { onPeriodChange: (period: 'hour') => void }) =>
    <button onClick={() => onPeriodChange('hour')}>Hour</button>,
}))
vi.mock('./components/WorkflowTable', () => ({ WorkflowTable: () => null }))
vi.mock('./components/FailureAnalytics', () => ({ FailureAnalytics: () => null }))
vi.mock('./components/LabelDemand', () => ({ LabelDemand: () => null }))
vi.mock('./components/ExternalEvidenceOverview', () => ({ CommitStatusOverview: () => null }))
vi.mock('./components/ExternalActivityChart', () => ({ ExternalActivityChart: () => null }))

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

describe('URL navigation', () => {
  beforeEach(() => {
    window.history.replaceState(null, '', '/')
    initCsrf.mockResolvedValue(undefined)
    getRepositories.mockResolvedValue({ repositories: [] })
    getMetrics.mockResolvedValue({})
    getCheckRunOptions.mockResolvedValue({ repositories: [], providers: [], truncated: false })
    getCheckRunStates.mockResolvedValue({ checks: [], next_before_id: 0 })
    getCommitStatusStates.mockResolvedValue({ statuses: [], next_before_id: 0 })
    getCurrentPRSummary.mockResolvedValue({ enabled: false })
    getExternalCheckSummary.mockResolvedValue({ running: 0, pending: 0, stale: 0, unknown: 0, completed: 0, active: [] })
    useSSE.mockReturnValue({ connected: true })
  })
  afterEach(() => {
    cleanup()
    window.history.replaceState(null, '', '/')
    vi.resetAllMocks()
  })

  it('opens a bookmarked page and restores the page on Back and Forward', async () => {
    window.history.replaceState(null, '', '/#/external-checks?tab=statuses&context=quality&state=pending')
    render(<App />)
    expect(screen.getByRole('heading', { name: 'External Dashboard' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Commit statuses' })).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByLabelText('Context')).toHaveValue('quality')
    expect(screen.getByLabelText('Native state')).toHaveValue('pending')
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ context: 'quality', state: 'pending' }), expect.any(AbortSignal),
    ))
    fireEvent.click(screen.getByRole('button', { name: 'Navigate Failures' }))
    expect(window.location.hash).toBe('#/failures')
    expect(screen.getByRole('heading', { name: 'Failure Analytics' })).toBeInTheDocument()
    window.history.back()
    await waitFor(() => expect(screen.getByRole('heading', { name: 'External Dashboard' })).toBeInTheDocument())
    expect(window.location.hash).toBe('#/external-checks?tab=statuses&context=quality&state=pending')
    expect(screen.getByRole('button', { name: 'Commit statuses' })).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByLabelText('Context')).toHaveValue('quality')
    expect(screen.getByLabelText('Native state')).toHaveValue('pending')
    window.history.forward()
    await waitFor(() => expect(screen.getByRole('heading', { name: 'Failure Analytics' })).toBeInTheDocument())
  })

  it('keeps navigation on the allowed internal page when the fragment is invalid', async () => {
    window.history.replaceState(null, '', '/#//invalid.example')
    render(<App />)
    await waitFor(() => expect(getRepositories).toHaveBeenCalledOnce())
    expect(screen.getByRole('heading', { name: 'Dashboard' })).toBeInTheDocument()
    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: 'Navigate External Dashboard' }))
      await new Promise(resolve => setTimeout(resolve, 0))
    })
    expect(window.location.hash).toBe('#/external-checks')
    expect(screen.getByRole('heading', { name: 'External Dashboard' })).toBeInTheDocument()
    const length = window.history.length
    fireEvent.click(screen.getByRole('button', { name: 'Navigate External Dashboard' }))
    expect(window.history.length).toBe(length)
  })
})

describe('repository picker', () => {
  beforeEach(() => {
    initCsrf.mockResolvedValue(undefined)
    useSSE.mockReturnValue({ connected: false })
    getMetrics.mockResolvedValue({})
  })

  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
    vi.clearAllMocks()
  })

  it('shows loading and empty states while the repository list is fetched', async () => {
    const request = deferred<{ repositories: string[] }>()
    getRepositories.mockReturnValueOnce(request.promise)

    render(<App />)
    await waitFor(() => expect(getRepositories).toHaveBeenCalledOnce())
    fireEvent.click(screen.getByRole('button', { name: 'All repositories' }))

    expect(screen.getByRole('status')).toHaveTextContent('Loading repositories')

    request.resolve({ repositories: [] })
    expect(await screen.findByText('No repositories available.')).toBeInTheDocument()
  })

  it('shows an error and retries a failed repository request', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
    getRepositories
      .mockRejectedValueOnce(new Error('temporary failure'))
      .mockResolvedValueOnce({ repositories: ['owner/project'] })

    render(<App />)
    await waitFor(() => expect(getRepositories).toHaveBeenCalledOnce())
    fireEvent.click(screen.getByRole('button', { name: 'All repositories' }))

    expect(await screen.findByRole('alert')).toHaveTextContent('Could not load repositories.')
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(await screen.findByRole('button', { name: 'owner/project' })).toBeInTheDocument()
  })

  it('filters repository names case-insensitively and explains when there are no matches', async () => {
    getRepositories.mockResolvedValueOnce({
      repositories: ['owner/Autopilot', 'owner/another-project'],
    })

    render(<App />)
    await waitFor(() => expect(getRepositories).toHaveBeenCalledOnce())
    fireEvent.click(screen.getByRole('button', { name: 'All repositories' }))
    await screen.findByRole('button', { name: 'owner/Autopilot' })

    const search = screen.getByRole('textbox', { name: 'Search repositories' })
    fireEvent.change(search, { target: { value: 'AUTO' } })
    expect(screen.getByRole('button', { name: 'owner/Autopilot' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'owner/another-project' })).not.toBeInTheDocument()

    fireEvent.change(search, { target: { value: 'missing' } })
    expect(screen.getByText('No repositories match “missing”.')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Clear search' }))
    expect(screen.getByRole('button', { name: 'owner/Autopilot' })).toBeInTheDocument()
  })
})

describe('native metrics refresh', () => {
  beforeEach(() => {
    initCsrf.mockResolvedValue(undefined)
    getRepositories.mockResolvedValue({ repositories: [] })
    useSSE.mockReturnValue({ connected: true })
  })

  afterEach(() => {
    cleanup()
    vi.useRealTimers()
    vi.resetAllMocks()
  })

  it('applies fresh SSE immediately, ignores older SSE and does not refetch chart per event', async () => {
    vi.useFakeTimers()
    getMetrics.mockResolvedValue({
      current_metrics: { running_jobs: 0, queued_jobs: 0, running_runs: 0, queued_runs: 0 },
      job_counts_epoch: 'server-a', job_counts_revision: 10,
    })
    render(<App />)
    await act(async () => {})
    expect(screen.getByTestId('job-counts')).toHaveTextContent('0:0')
    const callbacks = useSSE.mock.lastCall![0]
    act(() => {
      callbacks.onMetricsUpdate({ running_jobs: 3, queued_jobs: 1, running_runs: 2, queued_runs: 1, epoch: 'server-a', revision: 11 })
    })
    expect(screen.getByTestId('job-counts')).toHaveTextContent('3:1')
    expect(screen.getByTestId('run-counts')).toHaveTextContent('2:1')
    act(() => {
      for (let i = 0; i < 20; i++) callbacks.onMetricsUpdate({
        running_jobs: 9, queued_jobs: 7, epoch: 'server-a', revision: 9,
      })
    })
    expect(screen.getByTestId('job-counts')).toHaveTextContent('3:1')
    expect(getMetrics).toHaveBeenCalledTimes(1)
    await act(async () => { await vi.advanceTimersByTimeAsync(30_000) })
    expect(getMetrics).toHaveBeenCalledTimes(2)
    expect(screen.getByTestId('job-counts')).toHaveTextContent('3:1')
    getMetrics.mockResolvedValue({
      current_metrics: { running_jobs: 0, queued_jobs: 0 },
      job_counts_epoch: 'server-a', job_counts_revision: 12,
    })
    await act(async () => { await vi.advanceTimersByTimeAsync(30_000) })
    expect(screen.getByTestId('job-counts')).toHaveTextContent('0:0')
  })

  it('cancels the old period and ignores its late result', async () => {
    const old = deferred<{ current_metrics: { running_jobs: number; queued_jobs: number } }>()
    getMetrics.mockReturnValueOnce(old.promise)
      .mockResolvedValue({ current_metrics: { running_jobs: 2, queued_jobs: 0 } })
    render(<App />)
    await waitFor(() => expect(getMetrics).toHaveBeenCalledTimes(1))
    const oldSignal = getMetrics.mock.calls[0][1] as AbortSignal
    fireEvent.click(screen.getByRole('button', { name: 'Hour' }))
    await waitFor(() => expect(screen.getByTestId('job-counts')).toHaveTextContent('2:0'))
    expect(oldSignal.aborted).toBe(true)
    await act(async () => { old.resolve({ current_metrics: { running_jobs: 8, queued_jobs: 9 } }) })
    expect(screen.getByTestId('job-counts')).toHaveTextContent('2:0')
    expect(getMetrics).toHaveBeenCalledTimes(2)
  })

  it('keeps last good metrics through a failed poll and recovers on the next poll', async () => {
    vi.useFakeTimers()
    const error = vi.spyOn(console, 'error').mockImplementation(() => {})
    try {
      getMetrics.mockResolvedValueOnce({ current_metrics: { running_jobs: 4, queued_jobs: 1 } })
        .mockRejectedValueOnce(new Error('offline'))
        .mockResolvedValue({ current_metrics: { running_jobs: 0, queued_jobs: 0 } })
      render(<App />)
      await act(async () => {})
      expect(screen.getByTestId('job-counts')).toHaveTextContent('4:1')
      await act(async () => { await vi.advanceTimersByTimeAsync(30_000) })
      expect(screen.getByTestId('job-counts')).toHaveTextContent('4:1')
      expect(screen.getByRole('status')).toHaveTextContent('Metrics refresh failed')
      await act(async () => { await vi.advanceTimersByTimeAsync(30_000) })
      expect(screen.getByTestId('job-counts')).toHaveTextContent('0:0')
      expect(screen.queryByText(/Metrics refresh failed/)).not.toBeInTheDocument()
    } finally {
      error.mockRestore()
    }
  })

  it('does not show a last-values claim on initial failure or carry it into a new period', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {})
    try {
      const next = deferred<unknown>()
      getMetrics.mockRejectedValueOnce(new Error('offline')).mockReturnValueOnce(next.promise)
      render(<App />)
      expect(await screen.findByText(/Metrics refresh failed/)).not.toHaveTextContent('Showing last available values')
      fireEvent.click(screen.getByRole('button', { name: 'Hour' }))
      expect(screen.queryByText(/Metrics refresh failed/)).not.toBeInTheDocument()
      await act(async () => { next.resolve({ current_metrics: { running_jobs: 1, queued_jobs: 0 } }) })
      expect(screen.getByTestId('job-counts')).toHaveTextContent('1:0')
    } finally {
      error.mockRestore()
    }
  })

  it('keeps live counts available across a reconnect when chart REST fails', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {})
    try {
      getMetrics.mockRejectedValue(new Error('chart unavailable'))
      render(<App />)
      await screen.findByText(/Metrics refresh failed/)
      const callbacks = useSSE.mock.lastCall![0]
      act(() => {
        callbacks.onStreamOpen()
        callbacks.onMetricsUpdate({ running_jobs: 4, queued_jobs: 1, running_runs: 2, queued_runs: 1, epoch: 'old', revision: 90 })
      })
      expect(screen.getByTestId('job-counts')).toHaveTextContent('4:1')
      act(() => {
        callbacks.onStreamOpen()
        callbacks.onMetricsUpdate({ running_jobs: 0, queued_jobs: 0, running_runs: 0, queued_runs: 0, epoch: 'new', revision: 1 })
      })
      expect(screen.getByTestId('job-counts')).toHaveTextContent('0:0')
      expect(screen.getByTestId('run-counts')).toHaveTextContent('0:0')
      expect(screen.getByText(/Metrics refresh failed/)).toBeInTheDocument()
    } finally {
      error.mockRestore()
    }
  })

  it('does not let a pre-reconnect initial REST response block the new stream', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {})
    try {
      const initial = deferred<unknown>()
      getMetrics.mockReturnValueOnce(initial.promise).mockRejectedValue(new Error('chart unavailable'))
      useSSE.mockReturnValue({ connected: false })
      const { rerender } = render(<App />)
      await waitFor(() => expect(getMetrics).toHaveBeenCalledTimes(1))
      const callbacks = useSSE.mock.lastCall![0]
      act(() => { callbacks.onStreamOpen() })
      useSSE.mockReturnValue({ connected: true })
      rerender(<App />)
      await act(async () => {
        initial.resolve({
          current_metrics: { running_jobs: 9, queued_jobs: 8 },
          job_counts_epoch: 'old', job_counts_revision: 90,
        })
      })
      await screen.findByText(/Metrics refresh failed/)
      act(() => {
        callbacks.onMetricsUpdate({ running_jobs: 2, queued_jobs: 1, running_runs: 1, queued_runs: 1, epoch: 'new', revision: 1 })
      })
      expect(screen.getByTestId('job-counts')).toHaveTextContent('2:1')
      expect(screen.getByTestId('run-counts')).toHaveTextContent('1:1')
    } finally {
      error.mockRestore()
    }
  })

  it('displays initial legacy counts even when reconnect chart refresh fails', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {})
    try {
      const initial = deferred<unknown>()
      getMetrics.mockReturnValueOnce(initial.promise).mockRejectedValue(new Error('chart unavailable'))
      useSSE.mockReturnValue({ connected: false })
      const { rerender } = render(<App />)
      await waitFor(() => expect(getMetrics).toHaveBeenCalledTimes(1))
      const callbacks = useSSE.mock.lastCall![0]
      act(() => { callbacks.onStreamOpen() })
      useSSE.mockReturnValue({ connected: true })
      rerender(<App />)
      await act(async () => {
        initial.resolve({ current_metrics: { running_jobs: 3, queued_jobs: 1 } })
      })
      await screen.findByText(/Metrics refresh failed/)
      expect(screen.getByTestId('job-counts')).toHaveTextContent('3:1')
      act(() => {
        callbacks.onMetricsUpdate({ running_jobs: 0, queued_jobs: 0, running_runs: 0, queued_runs: 0, epoch: 'new', revision: 1 })
      })
      expect(screen.getByTestId('job-counts')).toHaveTextContent('0:0')
    } finally {
      error.mockRestore()
    }
  })
})
