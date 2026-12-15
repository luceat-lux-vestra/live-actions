import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { WorkflowTable } from './WorkflowTable'

const { getWorkflowRuns, getWorkflowJobs } = vi.hoisted(() => ({
  getWorkflowRuns: vi.fn(), getWorkflowJobs: vi.fn(),
}))
vi.mock('../api/client', () => ({ getWorkflowRuns, getWorkflowJobs }))

describe('Workflow duration', () => {
  afterEach(() => {
    cleanup()
    vi.resetAllMocks()
  })

  it('does not use an original creation time or a zero timestamp for a rerun duration', async () => {
    const run = { id: 1, name: 'Build', status: 'completed', html_url: 'https://github.com/owner/repo/actions/runs/1',
      display_title: 'Build', conclusion: 'success', repository_name: 'owner/repo',
      created_at: '2026-01-01T00:00:00Z', updated_at: '2026-12-12T12:02:00Z', run_attempt: 2 }
    getWorkflowRuns.mockResolvedValue({ workflow_runs: [
      { ...run, run_started_at: '0001-01-01T00:00:00Z' },
      { ...run, id: 2, run_started_at: '' },
      { ...run, id: 3, run_started_at: '2026-12-12T12:00:00Z' },
      { ...run, id: 4, run_started_at: '2026-12-12T12:03:00Z' },
    ], pagination: { total_count: 4, total_pages: 1 } })
    render(<WorkflowTable ready refreshSignal={0} repo="" status="" />)
    for (const id of [1, 2, 4]) {
      const link = await screen.findByRole('link', { name: '#' + id })
      const row = link.closest('tr')!
      expect(within(row).getAllByRole('cell')[6]).toHaveTextContent(/^-$/)
    }
    const known = await screen.findByRole('link', { name: '#3' })
    expect(within(known.closest('tr')!).getAllByRole('cell')[6]).toHaveTextContent('2m 0s')
  })
})

describe('native workflow background refresh', () => {
  const run = {
    id: 1, name: 'Build', status: 'in_progress', conclusion: '',
    html_url: 'https://github.com/owner/repo/actions/runs/1',
    display_title: 'Build', repository_name: 'owner/repo',
    created_at: '2026-12-14T00:00:00Z', run_started_at: '2026-12-14T00:00:00Z',
    updated_at: '2026-12-14T00:00:00Z', run_attempt: 1,
  }
  const job = {
    id: 10, name: 'Unit tests', status: 'in_progress', labels: ['ubuntu-latest'],
    html_url: '', conclusion: '', run_id: 1, run_attempt: 1,
    created_at: run.created_at, started_at: run.run_started_at, completed_at: '',
  }
  const response = (runs = [run], totalPages = 2) => ({
    workflow_runs: runs, pagination: { total_count: runs.length, total_pages: totalPages },
  })
  function deferred<T>() {
    let resolve!: (value: T) => void
    let reject!: (reason: unknown) => void
    const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej })
    return { promise, resolve, reject }
  }
  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
    vi.resetAllMocks()
    vi.useRealTimers()
  })

  it('preserves the page, row identity and expanded jobs during refresh and transient failure', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
    const nextRuns = deferred<ReturnType<typeof response>>()
    const nextJobs = deferred<{ workflow_jobs: typeof job[] }>()
    getWorkflowRuns.mockResolvedValueOnce(response([{ ...run, id: 2 }]))
      .mockResolvedValueOnce(response())
      .mockReturnValueOnce(nextRuns.promise)
      .mockRejectedValueOnce(new Error('offline'))
    getWorkflowJobs.mockResolvedValueOnce({ workflow_jobs: [job] })
      .mockReturnValueOnce(nextJobs.promise)
      .mockRejectedValueOnce(new Error('offline'))
    const { rerender } = render(<WorkflowTable ready refreshSignal={0} repo="" status="" />)
    await screen.findByRole('link', { name: '#2' })
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    const row = (await screen.findByRole('link', { name: '#1' })).closest('tr')!
    fireEvent.click(row)
    await screen.findByText('Unit tests')
    rerender(<WorkflowTable ready refreshSignal={1} repo="" status="" />)
    await waitFor(() => expect(getWorkflowRuns).toHaveBeenCalledTimes(3))
    expect(screen.getByText('2 / 2')).toBeInTheDocument()
    expect(screen.getByText('Unit tests')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: '#1' }).closest('tr')).toBe(row)
    await act(async () => {
      nextRuns.resolve(response([{ ...run, status: 'completed', conclusion: 'success' }]))
      nextJobs.resolve({ workflow_jobs: [{ ...job, status: 'completed', conclusion: 'success' }] })
    })
    expect(screen.getByText('Unit tests')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: '#1' }).closest('tr')).toBe(row)
    rerender(<WorkflowTable ready refreshSignal={2} repo="" status="" />)
    await screen.findByText('Could not refresh workflow runs. Retrying automatically.')
    await screen.findByText('Could not refresh jobs. Retrying automatically.')
    expect(screen.getByText('Unit tests')).toBeInTheDocument()
    expect(screen.getByText('2 / 2')).toBeInTheDocument()
  })

  it('ignores a previous filter response after the query changes', async () => {
    const pending = deferred<ReturnType<typeof response>>()
    getWorkflowRuns.mockReturnValueOnce(pending.promise)
      .mockResolvedValueOnce(response([{ ...run, id: 3 }], 1))
    const { rerender } = render(<WorkflowTable ready refreshSignal={0} repo="old" status="" />)
    await waitFor(() => expect(getWorkflowRuns).toHaveBeenCalledTimes(1))
    const oldSignal = getWorkflowRuns.mock.calls[0][4] as AbortSignal
    rerender(<WorkflowTable ready refreshSignal={0} repo="new" status="" />)
    await screen.findByRole('link', { name: '#3' })
    expect(oldSignal.aborted).toBe(true)
    await act(async () => { pending.resolve(response()) })
    expect(screen.queryByRole('link', { name: '#1' })).not.toBeInTheDocument()
  })

  it('polls without SSE and refreshes on reconnect', async () => {
    vi.useFakeTimers()
    getWorkflowRuns.mockResolvedValue(response([run], 1))
    const { rerender } = render(<WorkflowTable ready refreshSignal={0} connected={false} repo="" status="" />)
    await act(async () => {})
    expect(getWorkflowRuns).toHaveBeenCalledTimes(1)
    await act(async () => { await vi.advanceTimersByTimeAsync(30_000) })
    expect(getWorkflowRuns).toHaveBeenCalledTimes(2)
    rerender(<WorkflowTable ready refreshSignal={0} connected repo="" status="" />)
    await act(async () => {})
    expect(getWorkflowRuns).toHaveBeenCalledTimes(3)
  })

  it('cancels an older jobs request when the run advances to a new attempt', async () => {
    const previous = deferred<{ workflow_jobs: typeof job[] }>()
    getWorkflowRuns.mockResolvedValueOnce(response([run], 1))
      .mockResolvedValue(response([{ ...run, run_attempt: 2 }], 1))
    getWorkflowJobs.mockReturnValueOnce(previous.promise)
      .mockResolvedValue({ workflow_jobs: [{ ...job, id: 11, name: 'Current attempt tests', run_attempt: 2 }] })
    const { rerender } = render(<WorkflowTable ready refreshSignal={0} repo="" status="" />)
    const row = (await screen.findByRole('link', { name: '#1' })).closest('tr')!
    fireEvent.click(row)
    await waitFor(() => expect(getWorkflowJobs).toHaveBeenCalledTimes(1))
    const oldSignal = getWorkflowJobs.mock.calls[0][1] as AbortSignal
    rerender(<WorkflowTable ready refreshSignal={1} repo="" status="" />)
    await screen.findByText('Current attempt tests')
    expect(oldSignal.aborted).toBe(true)
    await act(async () => { previous.resolve({ workflow_jobs: [] }) })
    expect(screen.getByText('Current attempt tests')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: '#1' }).closest('tr')).toBe(row)
  })

  it('keeps the expanded run on a rerun and refreshes its attempt evidence', async () => {
    getWorkflowRuns.mockResolvedValueOnce(response([run], 1))
      .mockResolvedValue(response([{ ...run, run_attempt: 2 }], 1))
    getWorkflowJobs.mockResolvedValueOnce({ workflow_jobs: [job] })
      .mockResolvedValue({ workflow_jobs: [job, { ...job, id: 11, name: 'Rerun tests', run_attempt: 2 }] })
    const { rerender } = render(<WorkflowTable ready refreshSignal={0} repo="" status="" />)
    const row = (await screen.findByRole('link', { name: '#1' })).closest('tr')!
    fireEvent.click(row)
    await screen.findByText('Unit tests')
    rerender(<WorkflowTable ready refreshSignal={1} repo="" status="" />)
    await screen.findByText('Rerun tests')
    await screen.findByText('Earlier attempt')
    expect(screen.getByText('Current attempt')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: '#1' }).closest('tr')).toBe(row)
  })

  it('retains navigation after a different page fails without presenting previous rows as that page', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
    getWorkflowRuns.mockResolvedValueOnce(response([run], 2))
      .mockRejectedValueOnce(new Error('offline'))
      .mockResolvedValue(response([run], 2))
    render(<WorkflowTable ready refreshSignal={0} repo="" status="" />)
    await screen.findByRole('link', { name: '#1' })
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    await screen.findByText('Could not refresh workflow runs. Retrying automatically.')
    expect(screen.queryByRole('link', { name: '#1' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Previous' })).toBeEnabled()
    fireEvent.click(screen.getByRole('button', { name: 'Previous' }))
    await screen.findByRole('link', { name: '#1' })
  })

  it('updates running durations locally and freezes them on completion without timer-driven API requests', async () => {
    vi.useFakeTimers()
    vi.spyOn(document, 'hidden', 'get').mockReturnValue(false)
    const started = new Date('2026-12-14T00:00:00Z')
    vi.setSystemTime(new Date(started.getTime() + 10_000))
    getWorkflowRuns.mockResolvedValueOnce(response([run], 1))
      .mockResolvedValue(response([{ ...run, status: 'completed', conclusion: 'success', updated_at: '2026-12-14T00:00:13Z' }], 1))
    getWorkflowJobs.mockResolvedValueOnce({ workflow_jobs: [job] })
      .mockResolvedValue({ workflow_jobs: [{ ...job, status: 'completed', conclusion: 'success', completed_at: '2026-12-14T00:00:13Z' }] })
    const { rerender } = render(<WorkflowTable ready refreshSignal={0} repo="" status="" />)
    await act(async () => {})
    const row = screen.getByRole('link', { name: '#1' }).closest('tr')!
    fireEvent.click(row)
    await act(async () => {})
    const jobRow = screen.getByText('Unit tests').closest('tr')!
    expect(within(row).getAllByRole('cell')[6]).toHaveTextContent('10s')
    expect(within(jobRow).getAllByRole('cell')[4]).toHaveTextContent('10s')
    // Simulate webhook latency: the live estimate exceeds the real end.
    await act(async () => { await vi.advanceTimersByTimeAsync(5_000) })
    expect(within(row).getAllByRole('cell')[6]).toHaveTextContent('15s')
    expect(within(jobRow).getAllByRole('cell')[4]).toHaveTextContent('15s')
    expect(getWorkflowRuns).toHaveBeenCalledTimes(1)
    expect(getWorkflowJobs).toHaveBeenCalledTimes(1)
    rerender(<WorkflowTable ready refreshSignal={1} repo="" status="" />)
    await act(async () => {})
    await act(async () => { await vi.advanceTimersByTimeAsync(4_000) })
    expect(within(row).getAllByRole('cell')[6]).toHaveTextContent('13s')
    expect(within(jobRow).getAllByRole('cell')[4]).toHaveTextContent('13s')
    expect(screen.getByRole('link', { name: '#1' }).closest('tr')).toBe(row)
    expect(getWorkflowRuns).toHaveBeenCalledTimes(2)
    expect(getWorkflowJobs).toHaveBeenCalledTimes(2)
  })

  it('uses corrected page totals even if loading the corrected last page fails', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
    getWorkflowRuns.mockResolvedValueOnce(response([{ ...run, id: 1 }], 3))
      .mockResolvedValueOnce(response([{ ...run, id: 2 }], 3))
      .mockResolvedValueOnce(response([{ ...run, id: 3 }], 3))
      .mockResolvedValueOnce(response([], 2))
      .mockRejectedValueOnce(new Error('offline'))
    const { rerender } = render(<WorkflowTable ready refreshSignal={0} repo="" status="" />)
    await screen.findByRole('link', { name: '#1' })
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    await screen.findByRole('link', { name: '#2' })
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    await screen.findByRole('link', { name: '#3' })
    rerender(<WorkflowTable ready refreshSignal={1} repo="" status="" />)
    await screen.findByText('Could not refresh workflow runs. Retrying automatically.')
    expect(screen.getByText('2 / 2')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Previous' })).toBeEnabled()
    expect(screen.getByRole('button', { name: 'Next' })).toBeDisabled()
  })
})

describe('Expanded workflow jobs', () => {
  afterEach(() => {
    cleanup()
    vi.resetAllMocks()
  })

  it('ignores an older request after collapsing and reopening the row', async () => {
    const run = { id: 1, name: 'Build', status: 'completed', html_url: 'https://github.com/owner/repo/actions/runs/1',
      display_title: 'Build', conclusion: 'success', repository_name: 'owner/repo',
      created_at: '2026-01-01T00:00:00Z', updated_at: '2026-12-12T12:02:00Z',
      run_started_at: '2026-12-12T12:00:00Z', run_attempt: 2 }
    getWorkflowRuns.mockResolvedValue({ workflow_runs: [run], pagination: { total_count: 1, total_pages: 1 } })
    const job = { id: 2, name: 'New job', status: 'completed', conclusion: 'success',
      labels: [], run_id: 1, run_attempt: 2 }
    let finishOld!: (value: { workflow_jobs: typeof job[] }) => void
    const old = new Promise<{ workflow_jobs: typeof job[] }>((resolve) => { finishOld = resolve })
    getWorkflowJobs.mockReturnValueOnce(old).mockResolvedValueOnce({ workflow_jobs: [job] })
    render(<WorkflowTable ready refreshSignal={0} repo="" status="" />)
    const row = (await screen.findByRole('link', { name: '#1' })).closest('tr')!
    fireEvent.click(row)
    await waitFor(() => expect(getWorkflowJobs).toHaveBeenCalledTimes(1))
    fireEvent.click(row)
    fireEvent.click(row)
    await screen.findByText('New job')
    await act(async () => { finishOld({ workflow_jobs: [{ ...job, name: 'Old job', run_attempt: 1 }] }); await old })
    expect(screen.getByText('New job')).toBeInTheDocument()
    expect(screen.queryByText('Old job')).not.toBeInTheDocument()
  })
})
