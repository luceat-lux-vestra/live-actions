import type { CurrentPRSummary } from './types'

type Enabled = Extract<CurrentPRSummary, { enabled: true }>
export function currentFixture(): Enabled {
  const now = new Date()
  const oldest = new Date(now.getTime() - 1000).toISOString()
  const coverage = { running: 0, pending: 0, terminal: 0, repositories: 19, fresh_repositories: 19, unknown_repositories: 0, known_heads: 5, fresh_heads: 5, timing_unavailable: 0, complete: true, truncated: false, oldest_sample: oldest }
  const repository_id = '9007199254740993'
  const app_id = '9223372036854775807'
  const head_sha = 'a'.repeat(40)
  return { enabled: true, as_of: now.toISOString(), freshness_seconds: 1800, app_ownership_current: true,
    checks: { ...coverage, running: 5 }, commit_statuses: { ...coverage, pending: 1 },
    active_checks: Array.from({ length: 5 }, (_, i) => ({ repository_id, repository: 'owner/review-only', head_sha, pr_numbers: [i+1], node_id: `opaque-${i}`, name: `Current check ${i}`, app_id, provider: 'New provider', status: 'IN_PROGRESS' })),
    pending_statuses: [{ repository_id, repository: 'owner/review-only', head_sha, node_id: 'opaque-status', context: 'New context', state: 'PENDING' }],
    providers: [{ id: app_id, label: 'New provider' }], repository_options: [{ id: repository_id, label: 'owner/review-only' }],
  }
}
