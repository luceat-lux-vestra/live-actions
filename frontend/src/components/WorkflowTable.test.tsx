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
