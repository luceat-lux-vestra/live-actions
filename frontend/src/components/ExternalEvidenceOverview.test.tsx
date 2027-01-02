import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, render, screen, waitFor } from '@testing-library/react'
import { CommitStatusOverview, ReviewEvidenceOverview } from './ExternalEvidenceOverview'

const { getCommitStatusSummary, getReviewActivitySummary } = vi.hoisted(() => ({
  getCommitStatusSummary: vi.fn(), getReviewActivitySummary: vi.fn(),
}))
vi.mock('../api/client', () => ({ getCommitStatusSummary, getReviewActivitySummary }))
const live = { ready: true, refreshSignal: 0, connected: true }

describe('External evidence overview', () => {
  afterEach(() => {
    cleanup()
    vi.resetAllMocks()
  })

  it('keeps pending separate from running and clears previous scope on error', async () => {
    getCommitStatusSummary.mockResolvedValueOnce({ pending: 9, stale: 1, success: 2, failure: 0, error: 0, unknown: 0 })
    const { rerender } = render(<CommitStatusOverview {...live} repositoryId="0" contextName="" />)
    expect(await screen.findByText('9')).toBeInTheDocument()
    expect(screen.queryByText('Running')).not.toBeInTheDocument()
    getCommitStatusSummary.mockRejectedValueOnce(new Error('unavailable'))
    rerender(<CommitStatusOverview {...live} repositoryId="12" contextName="ci/build" />)
    expect(await screen.findByText(/Counts unavailable/)).toBeInTheDocument()
    expect(screen.queryByText('9')).not.toBeInTheDocument()
    await waitFor(() => expect(getCommitStatusSummary).toHaveBeenLastCalledWith('12', 'ci/build', expect.any(AbortSignal)))
  })

  it('shows unclassified bot progress as evidence rather than execution status', async () => {
    getReviewActivitySummary.mockResolvedValue({ from: '2026-12-12T00:00:00Z', until: '2026-12-13T00:00:00Z',
      requested: 2, progress_observed: 1, review_published: 0, rate_limit_observed: 0, failure_reported: 0, other: 0,
      latest: [{ id: 1, repository: { id: 1, full_name: 'owner/repo' }, pr: 2,
        provider: 'Unclassified', actor: 'custom[bot]', kind: 'progress_observed', mode: '',
        occurred_at: '2026-12-12T12:00:00Z' }] })
    render(<ReviewEvidenceOverview {...live} />)
    expect(await screen.findByText('custom[bot]')).toBeInTheDocument()
    expect(screen.getByText('Unclassified')).toBeInTheDocument()
    expect(screen.getByText('progress observed')).toBeInTheDocument()
    expect(screen.queryByText('Running')).not.toBeInTheDocument()
  })
})
