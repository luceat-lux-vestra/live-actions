import type { CurrentCheckPreview, CurrentIdentityOption, CurrentPRCoverage, CurrentPRSummary, CurrentStatusPreview } from './types'

const maxID = 9223372036854775807n
const isObj = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)
const nonnegative = (v: unknown): v is number => typeof v === 'number' && Number.isSafeInteger(v) && v >= 0
const isText = (v: unknown): v is string => typeof v === 'string' && v.length > 0
const time = (v: unknown): v is string => isText(v) && Number.isFinite(Date.parse(v))
const sha = (v: unknown): v is string => isText(v) && /^[0-9a-f]{40}$/i.test(v)

export function currentIdentity(v: unknown, unclassified = false): v is string {
  return typeof v === 'string' && ((unclassified && v === '-1') || (/^[1-9][0-9]{0,18}$/.test(v) && BigInt(v) <= maxID))
}

function coverage(v: unknown, at: number, ttl: number): v is CurrentPRCoverage {
  if (!isObj(v)) return false
  const keys = ['running', 'pending', 'terminal', 'repositories', 'fresh_repositories', 'unknown_repositories', 'known_heads', 'fresh_heads', 'timing_unavailable'] as const
  if (!keys.every(k => nonnegative(v[k])) || typeof v.complete !== 'boolean' || typeof v.truncated !== 'boolean') return false
  const c = v as unknown as CurrentPRCoverage
  if (c.fresh_repositories + c.unknown_repositories !== c.repositories || c.fresh_heads > c.known_heads) return false
  if (c.fresh_heads === 0 && (c.running > 0 || c.pending > 0 || c.terminal > 0 || c.timing_unavailable > 0)) return false
  if (c.complete && (c.truncated || c.unknown_repositories !== 0 || c.fresh_heads !== c.known_heads || c.repositories === 0)) return false
  if (c.oldest_sample === null) return !c.complete && c.fresh_repositories === 0 && c.fresh_heads === 0 && c.running === 0 && c.pending === 0 && c.terminal === 0
  if (!time(c.oldest_sample)) return false
  const age = at - Date.parse(c.oldest_sample)
  return age >= 0 && age < ttl
}

function option(v: unknown, provider: boolean): v is CurrentIdentityOption {
  return isObj(v) && currentIdentity(v.id, provider) && isText(v.label)
}
function options(v: unknown, provider: boolean): v is CurrentIdentityOption[] {
  return Array.isArray(v) && v.length <= 500 && v.every(x => option(x, provider)) && new Set(v.map(x => x.id)).size === v.length
}
function check(v: unknown): v is CurrentCheckPreview {
  return isObj(v) && currentIdentity(v.repository_id) && isText(v.repository) && sha(v.head_sha) && isText(v.node_id) && isText(v.name) &&
    currentIdentity(v.app_id, true) && isText(v.provider) && typeof v.status === 'string' && ['IN_PROGRESS', 'QUEUED', 'WAITING', 'REQUESTED', 'PENDING'].includes(v.status) &&
    Array.isArray(v.pr_numbers) && v.pr_numbers.length > 0 && v.pr_numbers.every(x => nonnegative(x) && x > 0)
}
function status(v: unknown): v is CurrentStatusPreview {
  return isObj(v) && currentIdentity(v.repository_id) && isText(v.repository) && sha(v.head_sha) && isText(v.node_id) && isText(v.context) && v.state === 'PENDING'
}

function matchesCheckPreview(coverage: CurrentPRCoverage, preview: CurrentCheckPreview[]) {
  const total = coverage.running + coverage.pending
  const running = preview.filter(row => row.status === 'IN_PROGRESS').length
  const pending = preview.length - running
  // For a full preview both categories must match exactly. For a bounded
  // prefix neither category may exceed its aggregate even when total > 25.
  return Number.isSafeInteger(total) && preview.length === Math.min(25, total) &&
    (total <= 25 ? running === coverage.running && pending === coverage.pending
      : running <= coverage.running && pending <= coverage.pending)
}

// Never let an older/incomplete/malformed wire response turn into a
// qualified zero. Disabled servers need not expose the new schema.
export function decodeCurrentPR(v: unknown): CurrentPRSummary {
  if (isObj(v) && v.enabled === false) return { enabled: false }
  if (!isObj(v) || v.enabled !== true || !time(v.as_of) || !nonnegative(v.freshness_seconds) || v.freshness_seconds === 0 ||
      typeof v.app_ownership_current !== 'boolean' ||
      !coverage(v.checks, Date.parse(v.as_of), v.freshness_seconds * 1000) ||
      !coverage(v.commit_statuses, Date.parse(v.as_of), v.freshness_seconds * 1000) ||
      !options(v.providers, true) || !options(v.repository_options, false) ||
      !Array.isArray(v.active_checks) || v.active_checks.length > 25 || !v.active_checks.every(check) ||
      !Array.isArray(v.pending_statuses) || v.pending_statuses.length > 25 || !v.pending_statuses.every(status) ||
      !matchesCheckPreview(v.checks, v.active_checks) ||
      v.commit_statuses.running !== 0 || v.commit_statuses.timing_unavailable !== 0 ||
      v.pending_statuses.length !== Math.min(25, v.commit_statuses.pending) ||
      (!v.app_ownership_current && v.checks.complete)) throw new Error('Current PR projection evidence unavailable.')
  return v as CurrentPRSummary
}
