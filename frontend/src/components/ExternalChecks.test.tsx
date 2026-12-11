import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { ExternalChecks } from './ExternalChecks'
import type { CheckRunState } from '../api/types'

const { getCheckRunOptions, getCheckRunStates, getCommitStatusStates } = vi.hoisted(() => ({
  getCheckRunOptions: vi.fn(),
  getCheckRunStates: vi.fn(),
  getCommitStatusStates: vi.fn(),
}))
vi.mock('../api/client', () => ({ getCheckRunOptions, getCheckRunStates, getCommitStatusStates }))

const state: CheckRunState = {
  first_observation_id: 1,
  last_received_at: '2026-12-11T12:01:00Z',
  ordering_uncertain: true,
  observation: { event: {
    repository: { id: 12, full_name: 'owner/repo' },
    check_run: {
      id: 41, name: 'Quality Gate', head_sha: '0123456789', status: 'completed',
      conclusion: 'neutral', details_url: 'javascript:alert(1)', html_url: '',
      started_at: null, completed_at: null, app: { id: 88, name: 'Arbitrary App', slug: 'arbitrary' },
      pull_requests: [],
    },
  } },
}

describe('ExternalChecks', () => {
  beforeEach(() => {
    getCheckRunOptions.mockResolvedValue({
      repositories: [{ id: 12, label: 'owner/repo' }],
      providers: [{ id: 88, label: 'Arbitrary App' }],
      truncated: false,
    })
    getCheckRunStates.mockResolvedValue({ checks: [state], next_before_id: 1 })
    getCommitStatusStates.mockResolvedValue({ statuses: [{
      first_observation_id: 4, last_received_at: '2026-12-11T12:01:00Z',
      event: { id: 44, repository: { id: 12, full_name: 'owner/repo' }, sha: '0123456789',
        context: 'custom/quality', state: 'success', description: 'Passed', target_url: 'javascript:alert(1)',
        created_at: '2026-12-11T12:00:00Z', updated_at: null, sender: { id: 77, login: 'service-bot' } },
    }], next_before_id: 0 })
  })
  afterEach(() => {
    cleanup()
    vi.resetAllMocks()
  })

  it('renders native values and uncertainty without unsafe links', async () => {
    render(<ExternalChecks ready refreshSignal={0} connected />)
    expect(await screen.findByText('Quality Gate')).toBeInTheDocument()
    expect(screen.getByText('neutral')).toBeInTheDocument()
    expect(screen.getByText('Ordering uncertain')).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'Quality Gate' })).not.toBeInTheDocument()
  })

  it('shows legacy statuses without identifying the sender as an app', async () => {
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await screen.findByText('Quality Gate')
    fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    expect(await screen.findByText('custom/quality')).toBeInTheDocument()
    expect(screen.getByText('service-bot')).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'custom/quality' })).not.toBeInTheDocument()
    fireEvent.change(screen.getByLabelText('Context'), { target: { value: 'custom/quality ' } })
    fireEvent.click(screen.getByRole('button', { name: 'Apply filters' }))
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ context: 'custom/quality ', beforeId: '0' }), expect.any(AbortSignal),
    ))
  })

  it('uses stable provider identity and resets pagination on filter changes', async () => {
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await screen.findByText('Quality Gate')
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ beforeId: '1' }), expect.any(AbortSignal),
    ))
    fireEvent.change(screen.getByLabelText('Provider'), { target: { value: '88' } })
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ appId: '88', beforeId: '0' }), expect.any(AbortSignal),
    ))
  })

  it.each(['checks', 'statuses'] as const)('queues same-filter refreshes in %s without aborting', async (source) => {
    const api = source === 'checks' ? getCheckRunStates : getCommitStatusStates
    let resolve!: (value: unknown) => void
    const delayed = new Promise((res) => { resolve = res })
    api.mockReturnValueOnce(delayed)
    const { rerender } = render(<ExternalChecks ready refreshSignal={0} connected />)
    if (source === 'statuses') fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    await waitFor(() => expect(api).toHaveBeenCalledTimes(1))
    const signal = api.mock.calls[0][1] as AbortSignal
    rerender(<ExternalChecks ready refreshSignal={1} connected />)
    rerender(<ExternalChecks ready refreshSignal={2} connected />)
    expect(signal.aborted).toBe(false)
    expect(api).toHaveBeenCalledTimes(1)
    await act(async () => {
      resolve(source === 'checks' ? { checks: [state], next_before_id: 0 } : { statuses: [], next_before_id: 0 })
      await delayed
    })
    await waitFor(() => expect(api).toHaveBeenCalledTimes(2))
    expect(signal.aborted).toBe(false)
  })

  it('cancels the previous query when a filter changes', async () => {
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await screen.findByText('Quality Gate')
    getCheckRunStates.mockReturnValueOnce(new Promise(() => {}))
    fireEvent.change(screen.getByLabelText('Provider'), { target: { value: '88' } })
    await waitFor(() => expect(getCheckRunStates).toHaveBeenCalledTimes(2))
    const signal = getCheckRunStates.mock.calls[1][1] as AbortSignal
    fireEvent.change(screen.getByLabelText('Provider'), { target: { value: '0' } })
    await waitFor(() => expect(getCheckRunStates).toHaveBeenCalledTimes(3))
    expect(signal.aborted).toBe(true)
  })

  it.each(['checks', 'statuses'] as const)('keeps %s data available during option discovery failures and recovery', async (source) => {
    const { rerender } = render(<ExternalChecks ready={false} refreshSignal={0} connected />)
    if (source === 'statuses') fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    getCheckRunOptions.mockRejectedValueOnce(new Error('discovery failed'))
    rerender(<ExternalChecks ready refreshSignal={0} connected />)
    const row = source === 'checks' ? 'Quality Gate' : 'custom/quality'
    const warning = /Filter choices could not be refreshed/
    expect(await screen.findByText(row)).toBeInTheDocument()
    expect(screen.getByText(warning)).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()

    rerender(<ExternalChecks ready refreshSignal={1} connected />)
    expect(await screen.findByRole('option', { name: 'owner/repo (12)' })).toBeInTheDocument()
    expect(screen.queryByText(warning)).not.toBeInTheDocument()

    getCheckRunOptions.mockRejectedValueOnce(new Error('background discovery failed'))
    rerender(<ExternalChecks ready refreshSignal={2} connected />)
    expect(await screen.findByText(warning)).toBeInTheDocument()
    expect(screen.getByText(row)).toBeInTheDocument()
    expect(screen.getByRole('option', { name: 'owner/repo (12)' })).toBeInTheDocument()

    rerender(<ExternalChecks ready refreshSignal={3} connected />)
    await waitFor(() => expect(screen.queryByText(warning)).not.toBeInTheDocument())
    expect(screen.getByText(row)).toBeInTheDocument()
  })
})
