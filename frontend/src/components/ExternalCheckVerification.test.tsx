import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { ExternalCheckVerification } from './ExternalCheckVerification'
import type { CheckVerificationTarget } from './ExternalCheckVerification'
import type { ExternalCheckVerificationResponse } from '../api/types'

const { getExternalCheckVerification } = vi.hoisted(() => ({ getExternalCheckVerification: vi.fn() }))
vi.mock('../api/client', () => ({ getExternalCheckVerification }))

const target: CheckVerificationTarget = {
  repositoryId: 12, checkRunId: 41, name: 'Quality Gate',
  lastReceivedAt: '2026-12-11T12:01:00Z', observationId: 3, observationRevision: 4, appId: 88,
  headSha: '0123456789012345678901234567890123456789',
}

function response(stale = false, selected = target): ExternalCheckVerificationResponse {
  const now = Date.now()
  const verifiedAt = new Date(now - (stale ? 7_200_000 : 60_000)).toISOString()
  return {
    enabled: true,
    recheck_due_at: new Date(Date.parse(verifiedAt) + 3_600_000).toISOString(),
    verification: {
      repository_id: selected.repositoryId, check_run_id: selected.checkRunId, app_id: 88,
      head_sha: target.headSha!, first_observation_id: 1, observation_id: selected.observationId, observation_revision: selected.observationRevision,
      last_received_at: selected.lastReceivedAt, verified_at: verifiedAt, status: 'completed', conclusion: 'failure',
      started_at: null, completed_at: '2026-12-11T12:02:00Z',
    },
  }
}

const props = {
  target, panelId: 'verification-41', ready: true, refreshSignal: 0, connected: true,
  onToggle: vi.fn(),
}

describe('External check API snapshot inspector', () => {
  beforeEach(() => { getExternalCheckVerification.mockResolvedValue(response()) })
  afterEach(() => { cleanup(); vi.resetAllMocks() })

  it('loads exactly one local snapshot only when expanded and labels provenance', async () => {
    const { rerender } = render(<ExternalCheckVerification {...props} expanded={false} />)
    expect(getExternalCheckVerification).not.toHaveBeenCalled()
    expect(screen.getByRole('button', { name: 'Inspect API snapshot for Quality Gate' })).toHaveAttribute('aria-expanded', 'false')
    rerender(<ExternalCheckVerification {...props} expanded />)
    const panel = screen.getByRole('region', { name: 'GitHub API snapshot for Quality Gate' })
    expect(await within(panel).findByText('Verified snapshot')).toBeInTheDocument()
    expect(within(panel).getByText('completed')).toBeInTheDocument()
    expect(within(panel).getByText('failure')).toBeInTheDocument()
    expect(within(panel).getByText('Verified at:')).toBeInTheDocument()
    expect(within(panel).getByText('Source observation revision:')).toBeInTheDocument()
    expect(within(panel).getByText(/not a live provider execution count/)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Inspect API snapshot for Quality Gate' })).toHaveAttribute('aria-controls', 'verification-41')
    expect(getExternalCheckVerification).toHaveBeenCalledExactlyOnceWith(12, 41, expect.any(AbortSignal))
  })

  it('keeps expired last-confirmed evidence visible without requiring recheck to be due', async () => {
    const value = response()
    value.verification!.verified_at = new Date(Date.now() - 3_600_000).toISOString()
    value.expires_at = new Date(Date.now() - 1_800_000).toISOString()
    value.recheck_due_at = new Date(Date.now() + 23 * 3_600_000).toISOString()
    getExternalCheckVerification.mockResolvedValue(value)
    render(<ExternalCheckVerification {...props} expanded />)
    expect(await screen.findByText('Expired snapshot · last confirmed')).toBeInTheDocument()
    expect(screen.getByText('completed')).toBeInTheDocument()
    expect(screen.getByText('Recheck eligible at:').nextElementSibling?.querySelector('time')).toHaveAttribute('datetime', value.recheck_due_at)
    expect(screen.queryByText('No matching verification for the displayed observation.')).not.toBeInTheDocument()
  })

  it('continues showing the exact eligibility date after both expiry and recheck eligibility pass', async () => {
    const value = response()
    value.verification!.verified_at = new Date(Date.now() - 25 * 3_600_000).toISOString()
    value.expires_at = new Date(Date.now() - 24.5 * 3_600_000).toISOString()
    value.recheck_due_at = new Date(Date.now() - 3_600_000).toISOString()
    getExternalCheckVerification.mockResolvedValue(value)
    render(<ExternalCheckVerification {...props} expanded />)
    expect(await screen.findByText('Expired snapshot · last confirmed')).toBeInTheDocument()
    expect(screen.getByText('Recheck eligible at:').nextElementSibling?.querySelector('time')).toHaveAttribute('datetime', value.recheck_due_at)
    expect(getExternalCheckVerification).toHaveBeenCalledTimes(1)
  })

  it('shows a recheck-due snapshot as stale, not fresh', async () => {
    getExternalCheckVerification.mockResolvedValue(response(true))
    render(<ExternalCheckVerification {...props} expanded />)
    expect(await screen.findByText('Stale snapshot · recheck due')).toBeInTheDocument()
    expect(screen.getByText('Showing the last successful API snapshot, not a new verification.')).toBeInTheDocument()
    expect(screen.queryByText('Verified snapshot')).not.toBeInTheDocument()
  })

  it('distinguishes disabled, unverified, and a transport error and supports retry', async () => {
    getExternalCheckVerification.mockResolvedValueOnce({ enabled: false, verification: null })
      .mockResolvedValueOnce({ enabled: true, verification: null })
      .mockRejectedValueOnce(new Error('local API unavailable'))
      .mockResolvedValueOnce(response())
    render(<ExternalCheckVerification {...props} expanded />)
    expect(await screen.findByText('Verification disabled.')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Refresh snapshot' }))
    expect(await screen.findByText('Unverified for this observation revision.')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Refresh snapshot' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Verification could not be loaded.')
    expect(screen.queryByText('failure')).not.toBeInTheDocument()
    expect(screen.queryByText('Recheck eligible at:')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Refresh snapshot' }))
    expect(await screen.findByText('Verified snapshot')).toBeInTheDocument()
  })

  it('never labels a mismatched or older observation as verified', async () => {
    const mismatched = response()
    mismatched.verification!.repository_id = 13
    getExternalCheckVerification.mockResolvedValueOnce(mismatched)
      .mockResolvedValueOnce({ ...response(), verification: { ...response().verification!, last_received_at: '2026-12-11T12:00:00Z' } })
    render(<ExternalCheckVerification {...props} expanded />)
    expect(await screen.findByText('No matching verification for the displayed observation.')).toBeInTheDocument()
    expect(screen.queryByText('failure')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Refresh snapshot' }))
    await waitFor(() => expect(getExternalCheckVerification).toHaveBeenCalledTimes(2))
    expect(screen.queryByText('Verified snapshot')).not.toBeInTheDocument()
  })

  it('refuses newer receipt, representative ID, and same-millisecond source revision mismatches', async () => {
    const original = response()
    getExternalCheckVerification
      .mockResolvedValueOnce({ ...original, verification: { ...original.verification!, observation_id: 4 } })
      .mockResolvedValueOnce({ ...original, verification: { ...original.verification!, observation_revision: 5 } })
      .mockResolvedValueOnce({ ...original, verification: { ...original.verification!, last_received_at: '2026-12-11T12:02:00Z' } })
      .mockResolvedValueOnce(original)
    render(<ExternalCheckVerification {...props} expanded />)
    expect(await screen.findByText('No matching verification for the displayed observation.')).toBeInTheDocument()
    for (let call = 2; call <= 3; call++) {
      fireEvent.click(screen.getByRole('button', { name: 'Refresh snapshot' }))
      await waitFor(() => expect(getExternalCheckVerification).toHaveBeenCalledTimes(call))
      expect(screen.queryByText('Verified snapshot')).not.toBeInTheDocument()
    }
    fireEvent.click(screen.getByRole('button', { name: 'Refresh snapshot' }))
    expect(await screen.findByText('Verified snapshot')).toBeInTheDocument()
  })

  it('aborts an old row lookup and never publishes its late result', async () => {
    let resolve!: (result: ExternalCheckVerificationResponse) => void
    getExternalCheckVerification.mockReturnValueOnce(new Promise<ExternalCheckVerificationResponse>((res) => { resolve = res }))
    const next = { ...target, checkRunId: 42, name: 'Other check' }
    const nextResponse = response(false, next)
    nextResponse.verification!.conclusion = 'success'
    getExternalCheckVerification.mockResolvedValueOnce(nextResponse)
    const { rerender } = render(<ExternalCheckVerification {...props} expanded />)
    await waitFor(() => expect(getExternalCheckVerification).toHaveBeenCalledTimes(1))
    const oldSignal = getExternalCheckVerification.mock.calls[0][2] as AbortSignal
    rerender(<ExternalCheckVerification {...props} target={next} panelId="verification-42" expanded />)
    expect(await screen.findByText('success')).toBeInTheDocument()
    expect(oldSignal.aborted).toBe(true)
    await act(async () => resolve(response()))
    expect(screen.queryByText('failure')).not.toBeInTheDocument()
  })

  it('aborts the previous revision even when its row identity and receipt timestamp stay the same', async () => {
    let resolve!: (result: ExternalCheckVerificationResponse) => void
    getExternalCheckVerification.mockReturnValueOnce(new Promise<ExternalCheckVerificationResponse>((res) => { resolve = res }))
    const next = { ...target, observationRevision: target.observationRevision + 1 }
    const nextResponse = response(false, next)
    nextResponse.verification!.conclusion = 'success'
    getExternalCheckVerification.mockResolvedValueOnce(nextResponse)
    const { rerender } = render(<ExternalCheckVerification {...props} expanded />)
    await waitFor(() => expect(getExternalCheckVerification).toHaveBeenCalledTimes(1))
    const oldSignal = getExternalCheckVerification.mock.calls[0][2] as AbortSignal
    rerender(<ExternalCheckVerification {...props} target={next} expanded />)
    expect(await screen.findByText('success')).toBeInTheDocument()
    expect(oldSignal.aborted).toBe(true)
    await act(async () => resolve(response()))
    expect(screen.queryByText('failure')).not.toBeInTheDocument()
  })

  it('does not query an unsafe numeric identity', () => {
    render(<ExternalCheckVerification {...props} target={{ ...target, checkRunId: Number.MAX_SAFE_INTEGER + 1 }} expanded />)
    expect(screen.getByRole('button', { name: 'Inspect API snapshot for Quality Gate' })).toBeDisabled()
    expect(getExternalCheckVerification).not.toHaveBeenCalled()
  })
})
