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

const coverageCountKeys = ['running', 'pending', 'terminal', 'repositories', 'fresh_repositories', 'unknown_repositories', 'known_heads', 'fresh_heads', 'timing_unavailable'] as const

function coverageCountsMatch(sample: CurrentPRCoverage): boolean {
  if (sample.fresh_repositories + sample.unknown_repositories !== sample.repositories || sample.fresh_heads > sample.known_heads) return false
  if (sample.fresh_heads === 0 && (sample.running > 0 || sample.pending > 0 || sample.terminal > 0 || sample.timing_unavailable > 0)) return false
  return !sample.complete || (!sample.truncated && sample.unknown_repositories === 0 && sample.fresh_heads === sample.known_heads && sample.repositories !== 0)
}

function coverageAgeQualified(sample: CurrentPRCoverage, at: number, ttl: number): boolean {
  if (sample.oldest_sample === null) return !sample.complete && sample.fresh_repositories === 0 && sample.fresh_heads === 0 && sample.running === 0 && sample.pending === 0 && sample.terminal === 0
  if (!time(sample.oldest_sample)) return false
  const age = at - Date.parse(sample.oldest_sample)
  return age >= 0 && age < ttl
}

function coverage(value: unknown, at: number, ttl: number): value is CurrentPRCoverage {
  if (!isObj(value)) return false
  if (!coverageCountKeys.every(key => nonnegative(value[key])) || typeof value.complete !== 'boolean' || typeof value.truncated !== 'boolean') return false
  const sample = value as unknown as CurrentPRCoverage
  return coverageCountsMatch(sample) && coverageAgeQualified(sample, at, ttl)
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

type CurrentHeader = Record<string, unknown> & { enabled: true; as_of: string; freshness_seconds: number; app_ownership_current: boolean }

function currentHeader(value: unknown): value is CurrentHeader {
  return isObj(value) && value.enabled === true && time(value.as_of) && nonnegative(value.freshness_seconds) &&
    value.freshness_seconds !== 0 && typeof value.app_ownership_current === 'boolean'
}

function qualifiedCheckRows(sample: CurrentPRCoverage, rows: unknown): boolean {
  return Array.isArray(rows) && rows.length <= 25 && rows.every(check) && matchesCheckPreview(sample, rows)
}

function qualifiedStatusRows(sample: CurrentPRCoverage, rows: unknown): boolean {
  return Array.isArray(rows) && rows.length <= 25 && rows.every(status) &&
    sample.running === 0 && sample.timing_unavailable === 0 && rows.length === Math.min(25, sample.pending)
}

// Never let an older/incomplete/malformed wire response turn into a
// qualified zero. Disabled servers need not expose the new schema.
export function decodeCurrentPR(value: unknown): CurrentPRSummary {
  if (isObj(value) && value.enabled === false) return { enabled: false }
  if (!currentHeader(value)) throw new Error('Current PR projection evidence unavailable.')
  const at = Date.parse(value.as_of)
  const ttl = value.freshness_seconds * 1000
  if (!coverage(value.checks, at, ttl) || !coverage(value.commit_statuses, at, ttl) ||
      !options(value.providers, true) || !options(value.repository_options, false) ||
      !qualifiedCheckRows(value.checks, value.active_checks) || !qualifiedStatusRows(value.commit_statuses, value.pending_statuses) ||
      (!value.app_ownership_current && value.checks.complete)) throw new Error('Current PR projection evidence unavailable.')
  return value as CurrentPRSummary
}
