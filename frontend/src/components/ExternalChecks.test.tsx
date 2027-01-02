import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { ExternalChecks } from './ExternalChecks'
import type { CheckRunState } from '../api/types'
import { currentFixture } from '../api/currentPR.fixture'

const { getCheckRunOptions, getCheckRunStates, getCommitStatusStates, getExternalCheckSummary, getCurrentPRSummary, getExternalCheckVerification, getReviewActivity, getReviewActivitySummary } = vi.hoisted(() => ({
  getCheckRunOptions: vi.fn(),
  getCheckRunStates: vi.fn(),
  getCommitStatusStates: vi.fn(),
  getExternalCheckSummary: vi.fn(),
  getCurrentPRSummary: vi.fn(),
  getExternalCheckVerification: vi.fn(),
  getReviewActivity: vi.fn(),
  getReviewActivitySummary: vi.fn(),
}))
vi.mock('./ExternalEvidenceOverview', async (importOriginal) => ({
  ...await importOriginal<typeof import('./ExternalEvidenceOverview')>(),
  CommitStatusOverview: () => null,
}))
vi.mock('./ExternalActivityChart', () => ({ ExternalActivityChart: () => null }))
vi.mock('../api/client', () => ({ getCheckRunOptions, getCheckRunStates, getCommitStatusStates, getExternalCheckSummary, getCurrentPRSummary, getExternalCheckVerification, getReviewActivity, getReviewActivitySummary }))

const state: CheckRunState = {
  first_observation_id: 1, observation_revision: 3,
  last_received_at: '2026-12-11T12:01:00Z',
  ordering_uncertain: true,
  observation: { id: 2, event: {
    repository: { id: 12, full_name: 'owner/repo' },
    check_run: {
      id: 41, name: 'Quality Gate', head_sha: '0123456789', status: 'completed',
      conclusion: 'neutral', details_url: 'javascript:alert(1)', html_url: '',
      started_at: null, completed_at: null, app: { id: 88, name: 'Arbitrary App', slug: 'arbitrary' },
      pull_requests: [],
    },
  } },
}

const reviewEarlier = '#/external-checks?tab=reviews&repo=0'
const reviewLater = '#/external-checks?tab=reviews'
const reviewFirstPage = { activity: [], next_before_id: 9 }
const reviewOlderPage = { activity: [], next_before_id: 0 }

function renderEquivalentReviewHistory() {
  window.history.replaceState(null, '', `/${reviewEarlier}`)
  window.history.pushState(null, '', `/${reviewLater}`)
  getReviewActivity.mockImplementation((cursor: string) => Promise.resolve(cursor === '0' ? reviewFirstPage : reviewOlderPage))
  getReviewActivitySummary.mockResolvedValue({
    requested: 3, progress_observed: 0, review_published: 2, rate_limit_observed: 0,
    failure_reported: 0, other: 0, latest: [],
    from: '2026-12-11T12:00:00Z', until: '2026-12-12T12:00:00Z',
  })
  return render(<ExternalChecks ready refreshSignal={0} connected />)
}

async function visitOlderReviewPage() {
  await waitFor(() => expect(screen.getByRole('button', { name: 'Next' })).toBeEnabled())
  fireEvent.click(screen.getByRole('button', { name: 'Next' }))
  await waitFor(() => expect(getReviewActivity).toHaveBeenLastCalledWith('9', expect.any(AbortSignal)))
  expect(screen.getByText('Page 2')).toBeInTheDocument()
}

describe('ExternalChecks', () => {
  beforeEach(() => {
    window.history.replaceState(null, '', '/#/external-checks')
    getCurrentPRSummary.mockResolvedValue({ enabled: false })
    getExternalCheckSummary.mockResolvedValue({ running: 3, pending: 2, stale: 1, unknown: 0, completed: 120, active: [] })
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
    window.history.replaceState(null, '', '/')
    vi.resetAllMocks()
  })


  it('restores applied check filters on a fresh mount and resets transient pagination', async () => {
    window.history.replaceState(null, '', '/#/external-checks?repo=12&app=88&status=completed&native=1')
    const { unmount } = render(<ExternalChecks ready refreshSignal={0} connected />)
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ repositoryId: '12', appId: '88', status: 'completed', includeNative: true, beforeId: '0' }), expect.any(AbortSignal),
    ))
    expect(screen.getByLabelText('Repository')).toHaveValue('12')
    expect(screen.getByLabelText('Provider')).toHaveValue('88')
    expect(screen.getByLabelText('Native status')).toHaveValue('completed')
    expect(screen.getByLabelText('Include native Actions')).toBeChecked()
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(expect.objectContaining({ beforeId: '1' }), expect.any(AbortSignal)))
    unmount()
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ repositoryId: '12', appId: '88', status: 'completed', includeNative: true, beforeId: '0' }), expect.any(AbortSignal),
    ))
    expect(screen.getByLabelText('Repository')).toHaveValue('12')
    expect(screen.getByLabelText('Provider')).toHaveValue('88')
    expect(screen.getByLabelText('Native status')).toHaveValue('completed')
    expect(screen.getByLabelText('Include native Actions')).toBeChecked()
  })

  it('restores subtab and applied filters from browser history', async () => {
    window.history.replaceState(null, '', '/#/external-checks?repo=12')
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(expect.objectContaining({ repositoryId: '12' }), expect.any(AbortSignal)))
    fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    await screen.findByLabelText('Context')
    fireEvent.change(screen.getByLabelText('Context'), { target: { value: 'custom/quality' } })
    fireEvent.change(screen.getByLabelText('Native state'), { target: { value: 'success' } })
    fireEvent.click(screen.getByRole('button', { name: 'Apply filters' }))
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenLastCalledWith(expect.objectContaining({ context: 'custom/quality', state: 'success' }), expect.any(AbortSignal)))
    expect(new URLSearchParams(window.location.hash.split('?')[1]).get('tab')).toBe('statuses')
    expect(new URLSearchParams(window.location.hash.split('?')[1]).get('context')).toBe('custom/quality')
    window.history.back()
    await waitFor(() => expect(screen.getByLabelText('Context')).toHaveValue(''))
    window.history.back()
    await waitFor(() => expect(screen.getByRole('button', { name: 'Check runs' })).toHaveAttribute('aria-pressed', 'true'))
    expect(screen.getByLabelText('Repository')).toHaveValue('12')
    window.history.forward()
    await waitFor(() => expect(screen.getByRole('button', { name: 'Commit statuses' })).toHaveAttribute('aria-pressed', 'true'))
    window.history.forward()
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ context: 'custom/quality', state: 'success', beforeId: '0' }), expect.any(AbortSignal),
    ))
    expect(screen.getByLabelText('Context')).toHaveValue('custom/quality')
    expect(screen.getByLabelText('Native state')).toHaveValue('success')
  })

  it('does not add history entries when an unchanged noncanonical filter is applied', async () => {
    const fragment = '#/external-checks?status=completed&repo=0'
    window.history.replaceState(null, '', `/${fragment}`)
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ status: 'completed', repositoryId: '0' }), expect.any(AbortSignal),
    ))
    expect(screen.getByLabelText('Native status')).toHaveValue('completed')
    const historyLength = window.history.length
    fireEvent.click(screen.getByRole('button', { name: 'Apply status' }))
    expect(window.history.length).toBe(historyLength)
    expect(window.location.hash).toBe(fragment)
  })

  it('resets unapplied text on Back and Forward between equivalent noncanonical history fragments', async () => {
    const earlier = '#/external-checks?repo=0&status=in_progress'
    const later = '#/external-checks?status=in_progress'
    window.history.replaceState(null, '', `/${earlier}`)
    window.history.pushState(null, '', `/${later}`)
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await screen.findByText('Quality Gate')
    const status = screen.getByLabelText('Native status')
    fireEvent.change(status, { target: { value: 'draft before Back' } })
    window.history.back()
    await waitFor(() => expect(window.location.hash).toBe(earlier))
    expect(status).toHaveValue('in_progress')
    fireEvent.change(status, { target: { value: 'draft before Forward' } })
    window.history.forward()
    await waitFor(() => expect(window.location.hash).toBe(later))
    expect(status).toHaveValue('in_progress')
  })

  it('applies the submitted status to the restored repository and provider even before React commits the restoration', async () => {
    window.history.replaceState(null, '', '/#/external-checks?repo=12&app=88&status=completed')
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ repositoryId: '12', appId: '88', status: 'completed' }), expect.any(AbortSignal),
    ))
    fireEvent.change(screen.getByLabelText('Native status'), { target: { value: 'queued' } })
    act(() => {
      // Simulate the browser already restoring its location while the React
      // update is queued. Dispatch Apply from the still-mounted old render.
      window.history.replaceState(null, '', '/#/external-checks?status=in_progress')
      window.dispatchEvent(new PopStateEvent('popstate'))
      expect(screen.getByLabelText('Repository')).toHaveValue('12')
      expect(screen.getByLabelText('Provider')).toHaveValue('88')
      fireEvent.click(screen.getByRole('button', { name: 'Apply status' }))
    })
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ repositoryId: '0', appId: '0', status: 'queued' }), expect.any(AbortSignal),
    ))
    expect(window.location.hash).toBe('#/external-checks?status=queued')
  })

  it('does not submit an obsolete check form after browser restoration switched to commit statuses', async () => {
    window.history.replaceState(null, '', '/#/external-checks?repo=12&app=88&status=completed')
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await screen.findByText('Quality Gate')
    fireEvent.change(screen.getByLabelText('Native status'), { target: { value: 'queued' } })
    const restored = '#/external-checks?tab=statuses&context=quality&state=pending'
    act(() => {
      window.history.replaceState(null, '', `/${restored}`)
      window.dispatchEvent(new PopStateEvent('popstate'))
      fireEvent.click(screen.getByRole('button', { name: 'Apply status' }))
    })
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ context: 'quality', state: 'pending' }), expect.any(AbortSignal),
    ))
    expect(window.location.hash).toBe(restored)
    expect(screen.getByRole('button', { name: 'Commit statuses' })).toHaveAttribute('aria-pressed', 'true')
  })

  it('discards an unapplied check status draft on Back and Forward but retains it during ordinary filter changes', async () => {
    window.history.replaceState(null, '', '/#/external-checks?status=in_progress')
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await screen.findByText('Quality Gate')
    const status = screen.getByLabelText('Native status')
    const repository = screen.getByLabelText('Repository')
    fireEvent.change(status, { target: { value: 'unsubmitted' } })
    fireEvent.change(repository, { target: { value: '12' } })
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ repositoryId: '12', status: 'in_progress' }), expect.any(AbortSignal),
    ))
    expect(status).toHaveValue('unsubmitted')
    window.history.back()
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ repositoryId: '0', status: 'in_progress' }), expect.any(AbortSignal),
    ))
    expect(status).toHaveValue('in_progress')
    fireEvent.change(status, { target: { value: 'another draft' } })
    window.history.forward()
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ repositoryId: '12', status: 'in_progress' }), expect.any(AbortSignal),
    ))
    expect(status).toHaveValue('in_progress')
  })

  it('discards unchanged applied commit-status drafts on Back and Forward without losing ordinary in-page input', async () => {
    window.history.replaceState(null, '', '/#/external-checks?tab=statuses&context=quality&state=pending')
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenCalled())
    const context = screen.getByLabelText('Context')
    const state = screen.getByLabelText('Native state')
    fireEvent.change(state, { target: { value: 'success' } })
    fireEvent.click(screen.getByRole('button', { name: 'Apply filters' }))
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ context: 'quality', state: 'success' }), expect.any(AbortSignal),
    ))
    fireEvent.change(context, { target: { value: 'unsubmitted' } })
    fireEvent.change(screen.getByLabelText('Repository'), { target: { value: '12' } })
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ repositoryId: '12', context: 'quality', state: 'success' }), expect.any(AbortSignal),
    ))
    expect(context).toHaveValue('unsubmitted')
    fireEvent.change(state, { target: { value: 'draft state' } })
    window.history.back()
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ repositoryId: '0', context: 'quality', state: 'success' }), expect.any(AbortSignal),
    ))
    expect(context).toHaveValue('quality')
    expect(state).toHaveValue('success')
    fireEvent.change(context, { target: { value: 'another context draft' } })
    window.history.back()
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ context: 'quality', state: 'pending' }), expect.any(AbortSignal),
    ))
    expect(context).toHaveValue('quality')
    fireEvent.change(context, { target: { value: 'forward context draft' } })
    window.history.forward()
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenLastCalledWith(
      expect.objectContaining({ context: 'quality', state: 'success' }), expect.any(AbortSignal),
    ))
    expect(context).toHaveValue('quality')
  })

  it.each(['checks', 'statuses'] as const)('resets transient %s pagination across equivalent restored fragments', async (source) => {
    const earlier = source === 'checks'
      ? '#/external-checks?repo=0&status=in_progress'
      : '#/external-checks?tab=statuses&repo=0&context=quality'
    const later = source === 'checks'
      ? '#/external-checks?status=in_progress'
      : '#/external-checks?tab=statuses&context=quality'
    const api = source === 'checks' ? getCheckRunStates : getCommitStatusStates
    const cursor = source === 'checks' ? '1' : '4'
    if (source === 'statuses') {
      const response = await getCommitStatusStates()
      getCommitStatusStates.mockClear()
      getCommitStatusStates.mockResolvedValue({ ...response, next_before_id: 4 })
    }
    window.history.replaceState(null, '', `/${earlier}`)
    window.history.pushState(null, '', `/${later}`)
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await waitFor(() => expect(screen.getByRole('button', { name: 'Next' })).toBeEnabled())
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    await waitFor(() => expect(api).toHaveBeenLastCalledWith(expect.objectContaining({ beforeId: cursor }), expect.any(AbortSignal)))
    expect(screen.getByText('Page 2')).toBeInTheDocument()

    window.history.back()
    await waitFor(() => expect(window.location.hash).toBe(earlier))
    await waitFor(() => expect(api).toHaveBeenLastCalledWith(expect.objectContaining({ beforeId: '0' }), expect.any(AbortSignal)))
    expect(screen.getByText('Page 1')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Previous' })).toBeDisabled()

    await waitFor(() => expect(screen.getByRole('button', { name: 'Next' })).toBeEnabled())
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    await waitFor(() => expect(api).toHaveBeenLastCalledWith(expect.objectContaining({ beforeId: cursor }), expect.any(AbortSignal)))
    window.history.forward()
    await waitFor(() => expect(window.location.hash).toBe(later))
    await waitFor(() => expect(api).toHaveBeenLastCalledWith(expect.objectContaining({ beforeId: '0' }), expect.any(AbortSignal)))
    expect(screen.getByText('Page 1')).toBeInTheDocument()
  })

  it('resets transient review pagination on equivalent Back and Forward without remounting the overview', async () => {
    renderEquivalentReviewHistory()
    const overview = screen.getByRole('region', { name: 'Review evidence overview' })
    await within(overview).findByText('3')
    await visitOlderReviewPage()
    fireEvent.click(screen.getByRole('button', { name: 'Review activity' }))
    expect(screen.getByText('Page 2')).toBeInTheDocument()

    window.history.back()
    await waitFor(() => expect(window.location.hash).toBe(reviewEarlier))
    await waitFor(() => expect(getReviewActivity).toHaveBeenLastCalledWith('0', expect.any(AbortSignal)))
    expect(screen.getByText('Page 1')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Previous' })).toBeDisabled()

    await visitOlderReviewPage()
    window.history.forward()
    await waitFor(() => expect(window.location.hash).toBe(reviewLater))
    await waitFor(() => expect(getReviewActivity).toHaveBeenLastCalledWith('0', expect.any(AbortSignal)))
    expect(screen.getByText('Page 1')).toBeInTheDocument()
    expect(screen.getByRole('region', { name: 'Review evidence overview' })).toBe(overview)
    expect(getReviewActivitySummary).toHaveBeenCalledTimes(1)
  })

  it('cancels an in-flight older review request on restoration and ignores its late result', async () => {
    renderEquivalentReviewHistory()
    await waitFor(() => expect(screen.getByRole('button', { name: 'Next' })).toBeEnabled())
    let resolveOlder!: (value: typeof reviewOlderPage) => void
    const delayed = new Promise<typeof reviewOlderPage>(resolve => { resolveOlder = resolve })
    getReviewActivity.mockImplementation((cursor: string) => cursor === '9' ? delayed : Promise.resolve(reviewFirstPage))
    await visitOlderReviewPage()
    const olderSignal = getReviewActivity.mock.lastCall?.[1] as AbortSignal

    window.history.back()
    await waitFor(() => expect(window.location.hash).toBe(reviewEarlier))
    await waitFor(() => expect(getReviewActivity).toHaveBeenLastCalledWith('0', expect.any(AbortSignal)))
    expect(olderSignal.aborted).toBe(true)
    await act(async () => {
      resolveOlder(reviewOlderPage)
      await delayed
    })
    expect(screen.getByText('Page 1')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Next' })).toBeEnabled()
    expect(getReviewActivitySummary).toHaveBeenCalledTimes(1)
  })

  it('discards a review pagination click from a render superseded by browser restoration', async () => {
    renderEquivalentReviewHistory()
    const next = screen.getByRole('button', { name: 'Next' })
    await waitFor(() => expect(next).toBeEnabled())
    act(() => {
      window.history.replaceState(null, '', `/${reviewEarlier}`)
      window.dispatchEvent(new PopStateEvent('popstate'))
      fireEvent.click(next)
    })
    expect(screen.getByText('Page 1')).toBeInTheDocument()
    expect(getReviewActivity).toHaveBeenCalledTimes(1)
    expect(getReviewActivity).toHaveBeenLastCalledWith('0', expect.any(AbortSignal))
    expect(getReviewActivitySummary).toHaveBeenCalledTimes(1)
  })

  it('does not refetch unchanged review first-page or overview on equivalent restoration', async () => {
    renderEquivalentReviewHistory()
    await waitFor(() => expect(screen.getByRole('button', { name: 'Next' })).toBeEnabled())
    const overview = screen.getByRole('region', { name: 'Review evidence overview' })
    await within(overview).findByText('3')
    window.history.back()
    await waitFor(() => expect(window.location.hash).toBe(reviewEarlier))
    expect(screen.getByText('Page 1')).toBeInTheDocument()
    expect(screen.getByRole('region', { name: 'Review evidence overview' })).toBe(overview)
    expect(getReviewActivity).toHaveBeenCalledTimes(1)
    expect(getReviewActivitySummary).toHaveBeenCalledTimes(1)
  })

  it('closes an open check verification on equivalent restoration without refetching the unchanged first page', async () => {
    const earlier = '#/external-checks?repo=0'
    const later = '#/external-checks'
    window.history.replaceState(null, '', `/${earlier}`)
    window.history.pushState(null, '', `/${later}`)
    const active = {
      repository_id: 12, check_run_id: 91, repository: 'owner/repo', name: 'Restored review',
      provider: 'Custom App', native_status: 'queued', category: 'stale',
      started_at: null, observed_at: '2026-12-11T12:01:00Z', last_received_at: '2026-12-11T12:01:00Z',
      observation_id: 1, observation_revision: 2,
    }
    getExternalCheckSummary.mockResolvedValue({
      running: 0, pending: 0, stale: 1, unknown: 0, completed: 120, active: [active],
    })
    getExternalCheckVerification.mockResolvedValue({
      enabled: true, recheck_due_at: new Date(Date.now() + 3600_000).toISOString(),
      verification: { repository_id: 12, check_run_id: 91, app_id: 88,
        head_sha: '0123456789012345678901234567890123456789', observation_id: 1, observation_revision: 2,
        last_received_at: active.last_received_at, verified_at: new Date().toISOString(),
        status: 'completed', conclusion: 'success' },
    })
    render(<ExternalChecks ready refreshSignal={0} connected />)
    expect(await screen.findByText('Quality Gate')).toBeInTheDocument()
    await screen.findByText(active.name)
    fireEvent.click(screen.getByRole('button', { name: 'Inspect API snapshot for Restored review' }))
    expect(await within(screen.getByRole('region', { name: 'GitHub API snapshot for Restored review' })).findByText('success')).toBeInTheDocument()
    const pageCalls = getCheckRunStates.mock.calls.length
    const summaryCalls = getExternalCheckSummary.mock.calls.length
    window.history.back()
    await waitFor(() => expect(window.location.hash).toBe(earlier))
    await waitFor(() => expect(screen.queryByRole('region', { name: 'GitHub API snapshot for Restored review' })).not.toBeInTheDocument())
    expect(getCheckRunStates).toHaveBeenCalledTimes(pageCalls)
    expect(getExternalCheckSummary).toHaveBeenCalledTimes(summaryCalls)
    expect(getExternalCheckVerification).toHaveBeenCalledTimes(1)
  })

  it('resets a history cursor before requesting a restored same-tab filter', async () => {
    window.history.replaceState(null, '', '/#/external-checks?repo=12')
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await screen.findByText('120')
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(expect.objectContaining({ repositoryId: '12', status: '', beforeId: '0' }), expect.any(AbortSignal)))
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(expect.objectContaining({ beforeId: '1' }), expect.any(AbortSignal)))
    fireEvent.change(screen.getByLabelText('Native status'), { target: { value: 'completed' } })
    fireEvent.click(screen.getByRole('button', { name: 'Apply status' }))
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(expect.objectContaining({ status: 'completed', beforeId: '0' }), expect.any(AbortSignal)))
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(expect.objectContaining({ status: 'completed', beforeId: '1' }), expect.any(AbortSignal)))
    const previousRequests = getCheckRunStates.mock.calls.length
    window.history.back()
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(expect.objectContaining({ repositoryId: '12', status: '', beforeId: '0' }), expect.any(AbortSignal)))
    expect(getCheckRunStates.mock.calls.slice(previousRequests).every(([filters]) => filters.beforeId === '0')).toBe(true)
    expect(getExternalCheckSummary).toHaveBeenCalledTimes(1)
  })

  it('shows a separate reconciled current partition without changing observed history', async () => {
    getExternalCheckSummary.mockResolvedValue({
      running: 7, pending: 5, stale: 8, unknown: 0, completed: 5563, active: [],
      current: { running: 1, pending: 0, running_scope_unproven: 3, pending_scope_unproven: 4, api_completed: 10, obsolete: 9, last_confirmed_terminal: 2, last_confirmed_nonterminal: 6, last_confirmed_obsolete: 3, unverified: 1, freshness_seconds: 1800, as_of: new Date().toISOString() },
    })
    render(<ExternalChecks ready refreshSignal={0} connected />)
    const current = screen.getByRole('region', { name: 'Verified GitHub API checks' })
    await within(current).findByText('API running (open PR)')
    expect(within(current).getByText(/partial: a bounded quota-aware sweep uses up to 40/)).toBeInTheDocument()
    expect(within(current).getByText('10')).toBeInTheDocument()
    const unprovenRunning = within(current).getByText('API running (scope unproven)').parentElement
    const unprovenPending = within(current).getByText('API pending (scope unproven)').parentElement
    if (!unprovenRunning || !unprovenPending) throw new Error('Missing API scope cards')
    expect(within(unprovenRunning).getByText('3')).toBeInTheDocument()
    expect(within(unprovenPending).getByText('4')).toBeInTheDocument()
    expect(within(current).getByText('Expired nonterminal evidence')).toBeInTheDocument()
    expect(within(current).getByText('9')).toBeInTheDocument()
    const history = screen.getByRole('region', { name: 'Check overview' })
    expect(within(history).getByText('7')).toBeInTheDocument()
    expect(within(history).getByText('5563')).toBeInTheDocument()
    expect(getExternalCheckVerification).not.toHaveBeenCalled()
  })

  it('preserves the full Unicode code-point limit in both native state filters', async () => {
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await screen.findByText('Quality Gate')
    const value = '😀'.repeat(128)
    const status = screen.getByLabelText('Native status')
    expect(status).toHaveAttribute('maxLength', '256')
    const overLimit = `${'界'.repeat(64)}X${'尾'.repeat(64)}`
    fireEvent.change(status, { target: { value: overLimit } })
    expect(status).toHaveValue(overLimit)
    expect(status).toHaveAttribute('aria-invalid', 'true')
    expect(screen.getByRole('button', { name: 'Apply status' })).toBeDisabled()
    fireEvent.change(status, { target: { value } })
    expect(status).toHaveValue(value)
    fireEvent.click(screen.getByRole('button', { name: 'Apply status' }))
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(expect.objectContaining({ status: value }), expect.any(AbortSignal)))

    fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    await screen.findByText('custom/quality')
    const state = screen.getByLabelText('Native state')
    expect(state).toHaveAttribute('maxLength', '256')
    fireEvent.change(state, { target: { value: overLimit } })
    expect(state).toHaveValue(overLimit)
    expect(screen.getByRole('button', { name: 'Apply filters' })).toBeDisabled()
    fireEvent.change(state, { target: { value } })
    expect(state).toHaveValue(value)
    const context = screen.getByLabelText('Context')
    const longContext = `${'界'.repeat(256)}X${'尾'.repeat(256)}`
    fireEvent.change(context, { target: { value: longContext } })
    expect(context).toHaveValue(longContext)
    expect(screen.getByRole('button', { name: 'Apply filters' })).toBeDisabled()
    fireEvent.change(context, { target: { value: '😀'.repeat(512) } })
    expect(screen.getByRole('button', { name: 'Apply filters' })).toBeEnabled()
    fireEvent.click(screen.getByRole('button', { name: 'Apply filters' }))
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenLastCalledWith(expect.objectContaining({ state: value }), expect.any(AbortSignal)))
  })

  it('does not refresh check data when another evidence stream changes', async () => {
    const { rerender } = render(<ExternalChecks ready connected refreshSignal={0} statusRefreshSignal={0} reviewRefreshSignal={0} />)
    expect(await screen.findByText('Quality Gate')).toBeInTheDocument()
    rerender(<ExternalChecks ready connected refreshSignal={0} statusRefreshSignal={1} reviewRefreshSignal={1} />)
    expect(getCheckRunStates).toHaveBeenCalledTimes(1)
    expect(getExternalCheckSummary).toHaveBeenCalledTimes(1)
    rerender(<ExternalChecks ready connected refreshSignal={1} statusRefreshSignal={1} reviewRefreshSignal={1} />)
    await waitFor(() => expect(getCheckRunStates).toHaveBeenCalledTimes(2))
    await waitFor(() => expect(getExternalCheckSummary).toHaveBeenCalledTimes(2))
    fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    expect(await screen.findByText('custom/quality')).toBeInTheDocument()
    rerender(<ExternalChecks ready connected refreshSignal={2} statusRefreshSignal={1} reviewRefreshSignal={2} />)
    expect(getCommitStatusStates).toHaveBeenCalledTimes(1)
    rerender(<ExternalChecks ready connected refreshSignal={2} statusRefreshSignal={2} reviewRefreshSignal={2} />)
    await waitFor(() => expect(getCommitStatusStates).toHaveBeenCalledTimes(2))
  })

  it('shows summary counts for the full scope and keeps them independent of pagination', async () => {
    render(<ExternalChecks ready refreshSignal={0} connected />)
    expect(await screen.findByText('120')).toBeInTheDocument()
    await screen.findByRole('option', { name: 'Arbitrary App (88)' })
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(expect.objectContaining({ beforeId: '1' }), expect.any(AbortSignal)))
    expect(getExternalCheckSummary).toHaveBeenCalledTimes(1)
    fireEvent.change(screen.getByLabelText('Native status'), { target: { value: 'completed' } })
    fireEvent.click(screen.getByRole('button', { name: 'Apply status' }))
    await waitFor(() => expect(getCheckRunStates).toHaveBeenLastCalledWith(expect.objectContaining({ status: 'completed', beforeId: '0' }), expect.any(AbortSignal)))
    expect(getExternalCheckSummary).toHaveBeenCalledTimes(1)
    fireEvent.change(screen.getByLabelText('Provider'), { target: { value: '88' } })
    await waitFor(() => expect(getExternalCheckSummary).toHaveBeenLastCalledWith('0', '88', false, expect.any(AbortSignal)))
  })

  it('shows a nonterminal preview independently of the recent history page', async () => {
    getExternalCheckSummary.mockResolvedValueOnce({
      running: 1, pending: 0, stale: 0, unknown: 0, completed: 100,
      active: [{ repository_id: 12, check_run_id: 91, repository: 'owner/repo', name: 'External CI build',
        provider: 'Custom App', native_status: 'in_progress', category: 'running',
        started_at: '2026-12-11T12:00:00Z', observed_at: '2026-12-11T12:01:00Z', last_received_at: '2026-12-11T12:01:00Z', observation_id: 1, observation_revision: 2 }],
    })
    render(<ExternalChecks ready refreshSignal={0} connected />)
    expect(await screen.findByText('External CI build')).toBeInTheDocument()
    expect(await screen.findByText('Quality Gate')).toBeInTheDocument()
  })

  it('inspects one verified snapshot without changing the observed stale and history counts', async () => {
    const active = {
      repository_id: 12, check_run_id: 91, repository: 'owner/repo', name: 'Stale review',
      provider: 'Custom App', native_status: 'queued', category: 'stale',
      started_at: null, observed_at: '2026-12-11T12:01:00Z', last_received_at: '2026-12-11T12:01:00Z', observation_id: 1, observation_revision: 2,
    }
    getExternalCheckSummary.mockResolvedValue({
      running: 0, pending: 0, stale: 2, unknown: 0, completed: 120,
      active: [active, { ...active, check_run_id: 92, name: 'Other review', observation_id: 3, observation_revision: 4 }],
    })
    getExternalCheckVerification.mockImplementation((_repositoryId, checkRunId) => Promise.resolve({
      enabled: true, recheck_due_at: new Date(Date.now() + 3600_000).toISOString(),
      verification: {
        repository_id: 12, check_run_id: checkRunId, app_id: 88, head_sha: "0123456789012345678901234567890123456789", observation_id: checkRunId === 91 ? 1 : 3, observation_revision: checkRunId === 91 ? 2 : 4,
        last_received_at: active.last_received_at, verified_at: new Date().toISOString(), status: 'completed',
        conclusion: checkRunId === 91 ? 'failure' : 'success',
      },
    }))
    render(<ExternalChecks ready refreshSignal={0} connected />)
    expect(await screen.findByText('Stale review')).toBeInTheDocument()
    expect(getExternalCheckVerification).not.toHaveBeenCalled()
    const overview = screen.getByRole('region', { name: 'Check overview' })
    const observedPreview = screen.getByRole('region', { name: 'Nonterminal check preview' })
    fireEvent.click(within(observedPreview).getByRole('button', { name: 'Inspect API snapshot for Stale review' }))
    const first = screen.getByRole('region', { name: 'GitHub API snapshot for Stale review' })
    expect(await within(first).findByText('failure')).toBeInTheDocument()
    expect(within(overview).getByText('120')).toBeInTheDocument()
    expect(within(overview).getByText('2')).toBeInTheDocument()
    expect(within(observedPreview).getAllByText('stale')).toHaveLength(2)
    expect(within(observedPreview).getAllByText('queued')).toHaveLength(2)
    expect(getExternalCheckVerification).toHaveBeenCalledTimes(1)
    fireEvent.click(within(observedPreview).getByRole('button', { name: 'Inspect API snapshot for Other review' }))
    expect(await within(screen.getByRole('region', { name: 'GitHub API snapshot for Other review' })).findByText('success')).toBeInTheDocument()
    expect(screen.queryByRole('region', { name: 'GitHub API snapshot for Stale review' })).not.toBeInTheDocument()
    expect(getExternalCheckVerification).toHaveBeenCalledTimes(2)
  })

  it('rejects an API snapshot for a later same-millisecond preview revision until the new row is displayed', async () => {
    const active = {
      repository_id: 12, check_run_id: 91, repository: 'owner/repo', name: 'Revision-sensitive review',
      provider: 'Custom App', native_status: 'queued', category: 'stale',
      started_at: null, observed_at: '2026-12-11T12:01:00Z', last_received_at: '2026-12-11T12:01:00Z',
      observation_id: 11, observation_revision: 12,
    }
    const overview = { running: 0, pending: 0, stale: 1, unknown: 0, completed: 120 }
    getExternalCheckSummary.mockResolvedValueOnce({ ...overview, active: [active] })
      .mockResolvedValue({ ...overview, active: [{ ...active, observation_revision: 13 }] })
    getExternalCheckVerification.mockResolvedValue({
      enabled: true, recheck_due_at: new Date(Date.now() + 3600_000).toISOString(),
      verification: {
        repository_id: 12, check_run_id: 91, app_id: 88, head_sha: '0123456789012345678901234567890123456789',
        observation_id: 11, observation_revision: 13, last_received_at: active.last_received_at,
        verified_at: new Date().toISOString(), status: 'completed', conclusion: 'failure',
      },
    })
    const { rerender } = render(<ExternalChecks ready refreshSignal={0} connected />)
    expect(await screen.findByText(active.name)).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Inspect API snapshot for Revision-sensitive review' }))
    expect(await screen.findByText('No matching verification for the displayed observation.')).toBeInTheDocument()
    expect(screen.queryByText('failure')).not.toBeInTheDocument()
    rerender(<ExternalChecks ready refreshSignal={1} connected />)
    await waitFor(() => expect(within(screen.getByRole('region', { name: 'GitHub API snapshot for Revision-sensitive review' })).getByText('failure')).toBeInTheDocument())
    const counts = screen.getByRole('region', { name: 'Check overview' })
    expect(within(counts).getByText('120')).toBeInTheDocument()
    expect(within(counts).getByText('1')).toBeInTheDocument()
  })

  it('distinguishes an unavailable overview from zero evidence and recovers on retry', async () => {
    getExternalCheckSummary.mockRejectedValueOnce(new Error('summary unavailable'))
    render(<ExternalChecks ready refreshSignal={0} connected />)
    const overview = screen.getByRole('region', { name: 'Check overview' })
    expect(await within(overview).findByText(/Counts unavailable/)).toBeInTheDocument()
    expect(within(overview).getAllByText('—')).toHaveLength(5)
    expect(within(overview).queryByText('No retained check evidence in this scope.')).not.toBeInTheDocument()
    expect(await screen.findByText('Quality Gate')).toBeInTheDocument()
    getExternalCheckSummary.mockResolvedValueOnce({ running: 0, pending: 0, stale: 0, unknown: 0, completed: 0, active: [] })
    fireEvent.click(within(overview).getByRole('button', { name: 'Retry overview' }))
    expect(await within(overview).findByText('No retained check evidence in this scope.')).toBeInTheDocument()
    expect(within(overview).getAllByText('0')).toHaveLength(5)
  })

  it('retains same-scope counts after refresh failure but not after scope change', async () => {
    const { rerender } = render(<ExternalChecks ready refreshSignal={0} connected />)
    const overview = screen.getByRole('region', { name: 'Check overview' })
    expect(await within(overview).findByText('120')).toBeInTheDocument()
    getExternalCheckSummary.mockRejectedValueOnce(new Error('refresh unavailable'))
    rerender(<ExternalChecks ready refreshSignal={1} connected />)
    expect(await within(overview).findByText(/Showing the last successful result/)).toBeInTheDocument()
    expect(within(overview).getByText('120')).toBeInTheDocument()
    getExternalCheckSummary.mockRejectedValueOnce(new Error('new scope unavailable'))
    fireEvent.change(screen.getByLabelText('Provider'), { target: { value: '88' } })
    expect(await within(overview).findByText(/Counts unavailable/)).toBeInTheDocument()
    expect(within(overview).queryByText('120')).not.toBeInTheDocument()
    expect(within(overview).getAllByText('—')).toHaveLength(5)
  })

  it.each(['checks', 'statuses'] as const)('keeps Previous available after a failed next page in %s', async (source) => {
    const api = source === 'checks' ? getCheckRunStates : getCommitStatusStates
    if (source === 'statuses') {
      const response = await getCommitStatusStates()
      getCommitStatusStates.mockClear()
      getCommitStatusStates.mockResolvedValue({ ...response, next_before_id: 4 })
    }
    render(<ExternalChecks ready refreshSignal={0} connected />)
    if (source === 'statuses') fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    await waitFor(() => expect(screen.getByRole('button', { name: 'Next' })).toBeEnabled())
    api.mockRejectedValueOnce(new Error('page unavailable'))
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    expect(await screen.findByRole('alert')).toBeInTheDocument()
    expect(screen.getByText('Page 2')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Next' })).toBeDisabled()
    fireEvent.click(screen.getByRole('button', { name: 'Previous' }))
    await waitFor(() => expect(api).toHaveBeenLastCalledWith(expect.objectContaining({ beforeId: '0' }), expect.any(AbortSignal)))
    expect(await screen.findByText(source === 'checks' ? 'Quality Gate' : 'custom/quality')).toBeInTheDocument()
  })

  it.each(['checks', 'statuses'] as const)('retains same-page %s rows after a refresh error', async (source) => {
    const api = source === 'checks' ? getCheckRunStates : getCommitStatusStates
    const { rerender } = render(<ExternalChecks ready refreshSignal={0} connected />)
    if (source === 'statuses') fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    const row = source === 'checks' ? 'Quality Gate' : 'custom/quality'
    expect(await screen.findByText(row)).toBeInTheDocument()
    api.mockRejectedValueOnce(new Error('refresh failed'))
    rerender(<ExternalChecks ready refreshSignal={1} connected />)
    expect(await screen.findByText(/Showing last successful result/)).toBeInTheDocument()
    expect(screen.getByText(row)).toBeInTheDocument()
  })

  it('renders native values and uncertainty without unsafe links', async () => {
    render(<ExternalChecks ready refreshSignal={0} connected />)
    expect(await screen.findByText('Quality Gate')).toBeInTheDocument()
    expect(screen.getByRole('group', { name: 'Activity source' })).toBeInTheDocument()
    expect(screen.getByText('neutral')).toBeInTheDocument()
    expect(screen.getByText('Ordering uncertain')).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'Quality Gate' })).not.toBeInTheDocument()
  })

  it.each(['/relative-check', 'https://user@example.com/check', 'https://:example@example.com/check'])(
    'rejects unsafe check details URL %s and uses the permitted fallback',
    async (detailsURL) => {
      getCheckRunStates.mockResolvedValue({ checks: [{ ...state, observation: { ...state.observation, event: {
        ...state.observation.event,
        check_run: { ...state.observation.event.check_run, details_url: detailsURL, html_url: 'https://example.com/check' },
      } } }], next_before_id: 0 })
      render(<ExternalChecks ready refreshSignal={0} connected />)
      const link = await screen.findByRole('link', { name: 'Quality Gate' })
      expect(link).toHaveAttribute('href', 'https://example.com/check')
      expect(link).toHaveAttribute('target', '_blank')
      expect(link).toHaveAttribute('rel', 'noopener noreferrer')
    },
  )

  it('hides stale current API preview evidence on summary failure but retains observations', async () => {
    getExternalCheckSummary.mockResolvedValueOnce({
      running: 0, pending: 0, stale: 1, unknown: 0, completed: 120,
      active: [{ repository_id: 12, check_run_id: 91, repository: 'owner/repo', name: 'Retained review',
        provider: 'Custom App', native_status: 'queued', category: 'stale', current_category: 'api_completed',
        current_verified_at: '2026-12-11T12:30:00Z', started_at: null,
        observed_at: '2026-12-11T12:01:00Z', last_received_at: '2026-12-11T12:01:00Z', observation_id: 1, observation_revision: 2 }],
    })
    const { rerender } = render(<ExternalChecks ready refreshSignal={0} connected />)
    const preview = await screen.findByRole('region', { name: 'Nonterminal check preview' })
    expect(within(preview).getByText('api completed')).toBeInTheDocument()
    expect(within(preview).getByText(new Date('2026-12-11T12:30:00Z').toLocaleString())).toBeInTheDocument()
    getExternalCheckSummary.mockRejectedValueOnce(new Error('summary unavailable'))
    rerender(<ExternalChecks ready refreshSignal={1} connected />)
    await screen.findByText(/Could not refresh the API-reconciled counts/)
    expect(within(preview).getByText('Retained review')).toBeInTheDocument()
    expect(within(preview).getByText('stale')).toBeInTheDocument()
    expect(within(preview).getByText('queued')).toBeInTheDocument()
    expect(within(preview).queryByText('api completed')).not.toBeInTheDocument()
    expect(within(preview).queryByText(new Date('2026-12-11T12:30:00Z').toLocaleString())).not.toBeInTheDocument()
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
    await screen.findByRole('option', { name: 'Arbitrary App (88)' })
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
    await screen.findByRole('option', { name: 'Arbitrary App (88)' })
    let resolvePrevious!: (value: unknown) => void
    const pending = new Promise(resolve => { resolvePrevious = resolve })
    getCheckRunStates.mockReturnValueOnce(pending)
    fireEvent.change(screen.getByLabelText('Provider'), { target: { value: '88' } })
    await waitFor(() => expect(getCheckRunStates).toHaveBeenCalledTimes(2))
    const signal = getCheckRunStates.mock.calls[1][1] as AbortSignal
    fireEvent.change(screen.getByLabelText('Provider'), { target: { value: '0' } })
    await waitFor(() => expect(getCheckRunStates).toHaveBeenCalledTimes(3))
    expect(signal.aborted).toBe(true)
    await act(async () => {
      resolvePrevious({
        checks: [{ ...state, observation: { ...state.observation, event: {
          ...state.observation.event, check_run: { ...state.observation.event.check_run, name: 'Cancelled result' },
        } } }],
        next_before_id: 0,
      })
      await pending
    })
    expect(screen.queryByText('Cancelled result')).not.toBeInTheDocument()
    expect(screen.getByText('Quality Gate')).toBeInTheDocument()
  })

  it.each(['checks', 'statuses'] as const)('keeps %s data available during option discovery failures and recovery', async (source) => {
    const { rerender } = render(<ExternalChecks ready={false} refreshSignal={0} connected />)
    if (source === 'statuses') fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    getCheckRunOptions.mockRejectedValueOnce(new Error('discovery failed'))
    rerender(<ExternalChecks ready refreshSignal={0} connected />)
    const row = source === 'checks' ? 'Quality Gate' : 'custom/quality'
    const warning = /Filter choices could not be refreshed/
    expect(await screen.findByText(row)).toBeInTheDocument()
    expect(await screen.findByText(warning)).toBeInTheDocument()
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

  it.each(['checks', 'statuses'] as const)('renders %s before slow filter discovery and waits for the batch before refreshing', async (source) => {
    const api = source === 'checks' ? getCheckRunStates : getCommitStatusStates
    const { rerender } = render(<ExternalChecks ready={false} refreshSignal={0} connected />)
    if (source === 'statuses') fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    let resolveOptions!: (value: unknown) => void
    const delayed = new Promise((resolve) => { resolveOptions = resolve })
    getCheckRunOptions.mockReturnValueOnce(delayed)

    rerender(<ExternalChecks ready refreshSignal={0} connected />)
    expect(await screen.findByText(source === 'checks' ? 'Quality Gate' : 'custom/quality')).toBeInTheDocument()
    expect(screen.queryByRole('option', { name: 'owner/repo (12)' })).not.toBeInTheDocument()

    rerender(<ExternalChecks ready refreshSignal={1} connected />)
    rerender(<ExternalChecks ready refreshSignal={2} connected />)
    expect(api).toHaveBeenCalledTimes(1)
    expect(getCheckRunOptions).toHaveBeenCalledTimes(1)
    await act(async () => {
      resolveOptions({ repositories: [{ id: 12, label: 'owner/repo' }], providers: [], truncated: false })
      await delayed
    })
    expect(await screen.findByRole('option', { name: 'owner/repo (12)' })).toBeInTheDocument()
    await waitFor(() => expect(api).toHaveBeenCalledTimes(2))
    expect(getCheckRunOptions).toHaveBeenCalledTimes(2)
  })

  it.each(['checks', 'statuses'] as const)('renders filter choices before slow %s observations', async (source) => {
    const api = source === 'checks' ? getCheckRunStates : getCommitStatusStates
    const { rerender } = render(<ExternalChecks ready={false} refreshSignal={0} connected />)
    if (source === 'statuses') fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    let rejectData!: (reason: Error) => void
    const delayed = new Promise((_resolve, reject) => { rejectData = reject })
    api.mockReturnValueOnce(delayed)
    rerender(<ExternalChecks ready refreshSignal={0} connected />)
    expect(await screen.findByRole('option', { name: 'owner/repo (12)' })).toBeInTheDocument()
    expect(screen.getByText(source === 'checks' ? 'Loading checks…' : 'Loading commit statuses…')).toBeInTheDocument()

    await act(async () => {
      rejectData(new Error('observations failed'))
      await delayed.catch(() => undefined)
    })
    expect(await screen.findByRole('alert')).toBeInTheDocument()
    expect(screen.getByRole('option', { name: 'owner/repo (12)' })).toBeInTheDocument()
  })

  it('ignores late discovery results from a cancelled filter generation', async () => {
    let resolveOptions!: (value: unknown) => void
    const delayed = new Promise((resolve) => { resolveOptions = resolve })
    getCheckRunOptions.mockReturnValueOnce(delayed)
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await screen.findByText('Quality Gate')
    const signal = getCheckRunOptions.mock.calls[0][0] as AbortSignal
    fireEvent.click(screen.getByLabelText('Include native Actions'))
    expect(await screen.findByRole('option', { name: 'owner/repo (12)' })).toBeInTheDocument()
    expect(signal.aborted).toBe(true)
    await act(async () => {
      resolveOptions({ repositories: [{ id: 999, label: 'obsolete/repo' }], providers: [], truncated: false })
      await delayed
    })
    expect(screen.queryByRole('option', { name: 'obsolete/repo (999)' })).not.toBeInTheDocument()
    expect(screen.getByRole('option', { name: 'owner/repo (12)' })).toBeInTheDocument()
  })

  it('shows current 5 independently from retained 93 running and 197 stale, with exact dynamic choices', async () => {
    getCurrentPRSummary.mockResolvedValue(currentFixture())
    getExternalCheckSummary.mockResolvedValue({ running: 93, pending: 0, stale: 197, unknown: 0, completed: 0, active: [] })
    getCheckRunOptions.mockResolvedValue({ repositories: [{ id: 12, label: 'owner/repo' }, { id: 9007199254740992, label: 'Unsafe rounded' }], providers: [{ id: 88, label: 'Old app' }], truncated: false })
    render(<ExternalChecks ready refreshSignal={0} connected />)
    const current = screen.getByRole('region', { name: 'Current open-PR check runs' })
    expect(await within(current).findByText('Complete sampled scope')).toBeInTheDocument()
    expect(within(current).getByText('5')).toBeInTheDocument()
    expect(within(current).getByRole('table', { name: 'Current sampled active checks' })).toBeInTheDocument()
    expect(within(current).queryByText('93')).not.toBeInTheDocument()
    const history = screen.getByRole('region', { name: 'Check overview' })
    expect(await within(history).findByText('93')).toBeInTheDocument()
    expect(within(history).getByText('197')).toBeInTheDocument()
    expect(within(history).getByText('Last observed running')).toBeInTheDocument()
    expect(within(history).getByText('Stale nonterminal evidence')).toBeInTheDocument()
    expect(within(history).getByText(/latest webhook observation was nonterminal/)).toBeInTheDocument()
    expect(within(history).queryByText(/completion was not observed/)).not.toBeInTheDocument()
    expect(within(history).queryByText('5')).not.toBeInTheDocument()
    expect(screen.getByRole('option', { name: 'owner/review-only (9007199254740993)' })).toBeInTheDocument()
    expect(screen.getByRole('option', { name: 'New provider (9223372036854775807)' })).toBeInTheDocument()
    expect(screen.queryByRole('option', { name: /Unsafe rounded/ })).not.toBeInTheDocument()
    expect(getExternalCheckVerification).not.toHaveBeenCalled()
    fireEvent.change(screen.getByLabelText('Repository'), { target: { value: '9007199254740993' } })
    await waitFor(() => expect(getCurrentPRSummary).toHaveBeenLastCalledWith('9007199254740993', '0', false, expect.any(AbortSignal)))
    fireEvent.change(screen.getByLabelText('Provider'), { target: { value: '9223372036854775807' } })
    await waitFor(() => expect(getCurrentPRSummary).toHaveBeenLastCalledWith('9007199254740993', '9223372036854775807', false, expect.any(AbortSignal)))
    expect(window.location.hash).toContain('repo=9007199254740993')
    expect(window.location.hash).toContain('app=9223372036854775807')
    fireEvent.click(screen.getByRole('button', { name: 'Commit statuses' }))
    const statuses = await screen.findByRole('region', { name: 'Current open-PR commit statuses' })
    expect(await within(statuses).findByText('New context')).toBeInTheDocument()
    expect(within(statuses).getByText('1')).toBeInTheDocument()
    expect(within(statuses).queryByText('Running')).not.toBeInTheDocument()
    expect(getCurrentPRSummary).toHaveBeenLastCalledWith('0', '0', false, expect.any(AbortSignal))
  })

  it('keeps the current projection scoped to the restored URL during a stale Apply and ignores the aborted result', async () => {
    let resolveOld!: (value: ReturnType<typeof currentFixture>) => void
    const complete = currentFixture()
    complete.checks.running = 0
    complete.active_checks = []
    getCurrentPRSummary.mockImplementationOnce(() => new Promise(resolve => { resolveOld = resolve }))
      .mockResolvedValue(complete)
    window.history.replaceState(null, '', '/#/external-checks?repo=12&app=88&status=completed')
    render(<ExternalChecks ready refreshSignal={0} connected />)
    await waitFor(() => expect(getCurrentPRSummary).toHaveBeenLastCalledWith('12', '88', false, expect.any(AbortSignal)))
    const oldSignal = getCurrentPRSummary.mock.lastCall?.[3] as AbortSignal
    const current = screen.getByRole('region', { name: 'Current open-PR check runs' })
    fireEvent.change(screen.getByLabelText('Native status'), { target: { value: 'queued' } })
    act(() => {
      window.history.replaceState(null, '', '/#/external-checks?status=in_progress')
      window.dispatchEvent(new PopStateEvent('popstate'))
      expect(screen.getByLabelText('Repository')).toHaveValue('12')
      expect(screen.getByLabelText('Provider')).toHaveValue('88')
      fireEvent.click(screen.getByRole('button', { name: 'Apply status' }))
    })
    await waitFor(() => expect(getCurrentPRSummary).toHaveBeenLastCalledWith('0', '0', false, expect.any(AbortSignal)))
    expect(window.location.hash).toBe('#/external-checks?status=queued')
    expect(oldSignal.aborted).toBe(true)
    expect(await within(current).findByText('No active checks in this complete sample.')).toBeInTheDocument()
    await act(async () => { resolveOld(currentFixture()); await Promise.resolve() })
    expect(within(current).queryByText('5')).not.toBeInTheDocument()
    expect(within(current).queryByRole('table')).not.toBeInTheDocument()
  })

  it('distinguishes partial sampled counts and unknown zero from a qualified zero', async () => {
    const data = currentFixture()
    data.checks = { ...data.checks, complete: false, fresh_repositories: 18, unknown_repositories: 1, truncated: true }
    getCurrentPRSummary.mockResolvedValueOnce(data)
    const { rerender } = render(<ExternalChecks ready refreshSignal={0} connected />)
    const current = screen.getByRole('region', { name: 'Current open-PR check runs' })
    expect(await within(current).findByText('5 sampled (partial)')).toBeInTheDocument()
    expect(within(current).getAllByText('—')).toHaveLength(2)
    expect(within(current).getByText(/Scope truncated/)).toBeInTheDocument()
    expect(within(current).queryByText('No active checks in this complete sample.')).not.toBeInTheDocument()
    const complete = currentFixture()
    complete.checks.running = 0
    complete.active_checks = []
    getCurrentPRSummary.mockResolvedValueOnce(complete)
    rerender(<ExternalChecks ready refreshSignal={1} connected />)
    expect(await within(current).findByText('No active checks in this complete sample.')).toBeInTheDocument()
    expect(within(current).getAllByText('0')).toHaveLength(3)
  })

  it('does not preserve current counts on errors, a new scope, or a late previous result', async () => {
    let resolveOld!: (value: ReturnType<typeof currentFixture>) => void
    getCurrentPRSummary.mockResolvedValueOnce(currentFixture()).mockImplementationOnce(() => new Promise(resolve => { resolveOld = resolve }))
    const { rerender } = render(<ExternalChecks ready refreshSignal={0} connected />)
    const current = screen.getByRole('region', { name: 'Current open-PR check runs' })
    expect(await within(current).findByText('5')).toBeInTheDocument()
    rerender(<ExternalChecks ready refreshSignal={1} connected />)
    await waitFor(() => expect(getCurrentPRSummary).toHaveBeenCalledTimes(2))
    const oldSignal = getCurrentPRSummary.mock.calls[1][3] as AbortSignal
    getCurrentPRSummary.mockRejectedValueOnce(new Error('new scope unavailable'))
    fireEvent.change(screen.getByLabelText('Repository'), { target: { value: '12' } })
    expect(await within(current).findByText('Current projection unavailable. Counts unknown.', { exact: false })).toBeInTheDocument()
    expect(oldSignal.aborted).toBe(true)
    await act(async () => { resolveOld(currentFixture()); await Promise.resolve() })
    expect(within(current).queryByText('5')).not.toBeInTheDocument()
    expect(within(current).queryByRole('table')).not.toBeInTheDocument()
  })

  it('expires current samples locally without issuing a provider or projection request', async () => {
    const data = currentFixture()
    data.freshness_seconds = 2
    getCurrentPRSummary.mockResolvedValue(data)
    const clock = vi.spyOn(performance, 'now').mockReturnValue(100)
    const wall = vi.spyOn(Date, 'now').mockReturnValue(100_000)
    const { rerender } = render(<ExternalChecks ready refreshSignal={0} connected />)
    const current = screen.getByRole('region', { name: 'Current open-PR check runs' })
    try {
      expect(await within(current).findByText('5')).toBeInTheDocument()
      clock.mockReturnValue(2200)
      wall.mockReturnValue(90_000)
      rerender(<ExternalChecks ready refreshSignal={0} connected />)
      expect(within(current).getByText('Sample expired — current counts unknown')).toBeInTheDocument()
      expect(within(current).queryByRole('table')).not.toBeInTheDocument()
      expect(getCurrentPRSummary).toHaveBeenCalledTimes(1)
      expect(getExternalCheckVerification).not.toHaveBeenCalled()
    } finally {
      wall.mockRestore()
      clock.mockRestore()
    }
  })


  it('expires the sampled overview on browser wake even if the monotonic clock stopped, without reviving on wall rollback', async () => {
    const data = currentFixture()
    data.freshness_seconds = 2
    getCurrentPRSummary.mockResolvedValue(data)
    const monotonic = vi.spyOn(performance, 'now').mockReturnValue(100)
    const wall = vi.spyOn(Date, 'now').mockReturnValue(100_000)
    const { rerender } = render(<ExternalChecks ready refreshSignal={0} connected />)
    const current = screen.getByRole('region', { name: 'Current open-PR check runs' })
    try {
      expect(await within(current).findByText('5')).toBeInTheDocument()
      wall.mockReturnValue(102_200)
      act(() => window.dispatchEvent(new Event('focus')))
      expect(within(current).getByText('Sample expired — current counts unknown')).toBeInTheDocument()
      expect(within(current).queryByRole('table')).not.toBeInTheDocument()
      wall.mockReturnValue(99_900)
      monotonic.mockReturnValue(101)
      rerender(<ExternalChecks ready refreshSignal={0} connected />)
      expect(within(current).getByText('Sample expired — current counts unknown')).toBeInTheDocument()
      expect(within(current).queryByText('5')).not.toBeInTheDocument()
      expect(getCurrentPRSummary).toHaveBeenCalledTimes(1)
      expect(getExternalCheckVerification).not.toHaveBeenCalled()
    } finally {
      wall.mockRestore()
      monotonic.mockRestore()
    }
  })

  it('rechecks wall-clock expiry with a bounded local timer even without a wake event', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] })
    const monotonic = vi.spyOn(performance, 'now').mockReturnValue(100)
    try {
      const data = currentFixture()
      data.freshness_seconds = 20
      getCurrentPRSummary.mockResolvedValue(data)
      render(<ExternalChecks ready refreshSignal={0} connected />)
      await act(async () => { await Promise.resolve() })
      const current = screen.getByRole('region', { name: 'Current open-PR check runs' })
      expect(within(current).getByText('5')).toBeInTheDocument()
      // Advance only wall time as a stand-in for a suspended monotonic clock;
      // no focus, visibility or provider event is emitted.
      vi.setSystemTime(Date.now() + 30_000)
      await act(async () => { vi.advanceTimersByTime(5000); await Promise.resolve() })
      expect(within(current).getByText('Sample expired — current counts unknown')).toBeInTheDocument()
      expect(within(current).queryByRole('table')).not.toBeInTheDocument()
      expect(getCurrentPRSummary).toHaveBeenCalledTimes(1)
    } finally {
      cleanup()
      monotonic.mockRestore()
      vi.useRealTimers()
    }
  })

  it('automatically hides an expiring current sample between local refreshes', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance', 'Date'] })
    try {
      const data = currentFixture()
      data.freshness_seconds = 2
      getCurrentPRSummary.mockResolvedValue(data)
      render(<ExternalChecks ready refreshSignal={0} connected />)
      await act(async () => { await Promise.resolve() })
      const current = screen.getByRole('region', { name: 'Current open-PR check runs' })
      expect(within(current).getByText('5')).toBeInTheDocument()
      await act(async () => { vi.advanceTimersByTime(1100); await Promise.resolve() })
      expect(within(current).getByText('Sample expired — current counts unknown')).toBeInTheDocument()
      expect(within(current).queryByRole('table')).not.toBeInTheDocument()
      expect(getCurrentPRSummary).toHaveBeenCalledTimes(1)
    } finally {
      cleanup()
      vi.useRealTimers()
    }
  })

})
