import { describe, expect, it } from 'vitest'
import { decodeCurrentPR } from './currentPR'
import { currentFixture } from './currentPR.fixture'
import type { CurrentPRSummary } from './types'

type Enabled = Extract<CurrentPRSummary, { enabled: true }>

describe('current PR wire schema', () => {
  it('preserves exact large decimal identities and separate coverage', () => {
    const payload = currentFixture()
    expect(decodeCurrentPR(payload)).toEqual(payload)
    expect(decodeCurrentPR({ enabled: false, providers: null })).toEqual({ enabled: false })
  })
  it('accepts the explicit unavailable check-name label without losing other coverage', () => {
    const payload = currentFixture()
    payload.active_checks[0].name = 'Check name unavailable'
    expect(decodeCurrentPR(payload)).toEqual(payload)
    for (const name of ['', null, 1, undefined]) {
      const malformed = { ...payload, active_checks: [{ ...payload.active_checks[0], name }, ...payload.active_checks.slice(1)] }
      expect(() => decodeCurrentPR(malformed)).toThrow('evidence unavailable')
    }
  })
  it('rejects absent, malformed or contradictory evidence rather than presenting qualified zero', () => {
    const changes: ((data: Enabled) => unknown)[] = [
      () => ({}), d => ({ ...d, checks: null }),
      d => ({ ...d, checks: { ...d.checks, running: -1 } }),
      d => ({ ...d, checks: { ...d.checks, pending: 1 } }),
      d => ({ ...d, checks: { ...d.checks, unknown_repositories: 1 } }),
      d => ({ ...d, checks: { ...d.checks, oldest_sample: null } }),
      d => ({ ...d, checks: { ...d.checks, oldest_sample: '2000-01-01T00:00:00Z' } }),
      d => ({ ...d, checks: { ...d.checks, truncated: true } }),
      d => ({ ...d, app_ownership_current: false }),
      d => ({ ...d, providers: [{ id: Number('9007199254740993'), label: 'Rounded' }] }),
      d => ({ ...d, repository_options: [{ id: '9223372036854775808', label: 'Overflow' }] }),
      d => ({ ...d, pending_statuses: [{ ...d.pending_statuses[0], state: 'SUCCESS' }] }),
      d => ({ ...d, active_checks: [{ ...d.active_checks[0], head_sha: 'wrong' }] }),
    ]
    for (const change of changes) expect(() => decodeCurrentPR(change(currentFixture()))).toThrow('evidence unavailable')
  })

  it.each([
    ['complete running-zero with running preview', (d: Enabled) => ({ ...d, checks: { ...d.checks, running: 0, pending: 5 } })],
    ['status contexts invent running', (d: Enabled) => ({ ...d, commit_statuses: { ...d.commit_statuses, running: 1 } })],
    ['status contexts invent native timing', (d: Enabled) => ({ ...d, commit_statuses: { ...d.commit_statuses, timing_unavailable: 1 } })],
    ['positive check lifecycle without qualified HEAD', (d: Enabled) => ({ ...d, checks: { ...d.checks, complete: false, fresh_repositories: 18, unknown_repositories: 1, fresh_heads: 0 } })],
    ['positive status lifecycle without qualified HEAD', (d: Enabled) => ({ ...d, commit_statuses: { ...d.commit_statuses, complete: false, fresh_repositories: 18, unknown_repositories: 1, fresh_heads: 0 } })],
    ['truncated preview larger than matching category', (d: Enabled) => ({ ...d,
      checks: { ...d.checks, running: 20, pending: 10 },
      active_checks: Array.from({ length: 25 }, (_, i) => ({ ...d.active_checks[0], node_id: `opaque-${i}` })),
    })],
  ] as const)('rejects %s', (_name, corrupt) => {
    expect(() => decodeCurrentPR(corrupt(currentFixture()))).toThrow('evidence unavailable')
  })

  it('accepts a complete sampled population with a legitimately truncated matching-category preview', () => {
    const data = currentFixture()
    data.checks.running = 25
    data.checks.pending = 5
    data.active_checks = Array.from({ length: 25 }, (_, i) => ({ ...data.active_checks[0], node_id: `opaque-${i}` }))
    expect(decodeCurrentPR(data)).toEqual(data)
  })

})
