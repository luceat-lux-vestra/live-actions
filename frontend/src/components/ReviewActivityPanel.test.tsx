import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { ReviewActivityPanel } from './ReviewActivityPanel'

const { getReviewActivity } = vi.hoisted(() => ({ getReviewActivity: vi.fn() }))
vi.mock('./ExternalEvidenceOverview', () => ({ ReviewEvidenceOverview: () => null }))
vi.mock('../api/client', () => ({ getReviewActivity }))

describe('ReviewActivityPanel', () => {
  afterEach(() => {
    cleanup()
    vi.resetAllMocks()
  })

  it('retains only the selected page when a refresh fails and clears the error after retry', async () => {
    const row = {
      id: 10, repository: { id: 1, full_name: 'owner/repo' }, pr: 2,
      provider: 'PR-Agent', actor: 'custom[bot]', kind: 'review_published',
      mode: 'incremental', event_type: 'issue_comment', source_id: 3,
      occurred_at: '2026-12-12T00:00:00Z', received_at: '2026-12-12T00:00:01Z',
    }
    getReviewActivity.mockResolvedValueOnce({ activity: [row], next_before_id: 9 })
      .mockRejectedValueOnce(new Error('refresh failed'))
      .mockResolvedValueOnce({ activity: [row], next_before_id: 9 })
      .mockRejectedValueOnce(new Error('older page failed'))
    const { rerender } = render(<ReviewActivityPanel ready restoration={0} refreshSignal={0} connected />)
    expect(await screen.findByText('owner/repo #2')).toBeInTheDocument()
    rerender(<ReviewActivityPanel ready restoration={0} refreshSignal={1} connected />)
    expect(await screen.findByRole('alert')).toHaveTextContent('Showing previously loaded data.')
    expect(screen.getByText('owner/repo #2')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    await waitFor(() => expect(screen.queryByRole('alert')).not.toBeInTheDocument())
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Could not load review activity.')
    expect(screen.queryByText('owner/repo #2')).not.toBeInTheDocument()
  })

  it('allows returning from a failed older page', async () => {
    getReviewActivity.mockImplementation((cursor: string) => cursor === '0'
      ? Promise.resolve({ activity: [], next_before_id: 9 })
      : Promise.reject(new Error('unavailable')))
    render(<ReviewActivityPanel ready restoration={0} refreshSignal={0} connected />)
    expect(screen.getByText(/most recently stored first/)).toBeInTheDocument()
    const next = screen.getByRole('button', { name: 'Next' })
    await waitFor(() => expect(next).toBeEnabled())
    fireEvent.click(next)
    expect(await screen.findByRole('alert')).toBeInTheDocument()
    expect(next).toBeDisabled()
    const previous = screen.getByRole('button', { name: 'Previous' })
    expect(previous).toBeEnabled()
    fireEvent.click(previous)
    await waitFor(() => expect(screen.getByText('Page 1')).toBeInTheDocument())
    await waitFor(() => expect(next).toBeEnabled())
    expect(previous).toBeDisabled()
  })
})
