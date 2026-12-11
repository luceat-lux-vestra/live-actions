import type {
  WorkflowRunsResponse,
  WorkflowJobsResponse,
  MetricsResponse,
  FailureAnalyticsResponse,
  LabelDemandResponse,
  RepositoriesResponse,
  Period,
  CheckRunOptions,
  CheckRunStatesResponse,
  CheckRunQuery,
  CommitStatusQuery,
  CommitStatusStatesResponse,
} from './types'

let csrfToken: string | null = null

function getCsrfToken(): string | null {
  return csrfToken
}

// Fetch /api/csrf to get the CSRF token and set the cookie
export async function initCsrf(): Promise<void> {
  if (getCsrfToken()) return
  await refreshCsrf()
}

// Force-refresh the CSRF token (called on init and after 403 errors)
async function refreshCsrf(signal?: AbortSignal): Promise<void> {
  try {
    const res = await fetch('/api/csrf', { credentials: 'same-origin', signal })
    if (!res.ok || signal?.aborted) return
    const data = await res.json()
    if (!signal?.aborted && typeof data?.token === 'string' && data.token) csrfToken = data.token
  } catch {
    // Non-fatal: API calls will fail with 403 if CSRF is missing
  }
}

function headers(): Record<string, string> {
  const csrf = getCsrfToken()
  const h: Record<string, string> = { 'Content-Type': 'application/json' }
  if (csrf) h['X-CSRF-Token'] = csrf
  return h
}

async function fetchJson<T>(url: string, signal?: AbortSignal): Promise<T> {
  const res = await fetch(url, {
    headers: headers(),
    credentials: 'same-origin',
    signal,
  })
  if (res.status === 403) {
    // CSRF token may be stale after server restart — refresh and retry once
    await refreshCsrf(signal)
    if (signal?.aborted) throw new DOMException('Request aborted', 'AbortError')
    const retry = await fetch(url, {
      headers: headers(),
      credentials: 'same-origin',
      signal,
    })
    if (!retry.ok) throw new Error(`${retry.status} ${retry.statusText}`)
    return retry.json()
  }
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`)
  return res.json()
}

function repoParam(repo: string): string {
  return repo ? `&repo=${encodeURIComponent(repo)}` : ''
}

export async function getWorkflowRuns(
  page = 1,
  limit = 25,
  repo = '',
  status = '',
): Promise<WorkflowRunsResponse> {
  const statusParam = status ? `&status=${encodeURIComponent(status)}` : ''
  return fetchJson(`/api/workflow-runs?page=${page}&limit=${limit}${repoParam(repo)}${statusParam}`)
}

export async function getWorkflowJobs(
  runId: number,
): Promise<WorkflowJobsResponse> {
  return fetchJson(`/api/workflow-jobs/${runId}`)
}

export async function getMetrics(period: Period): Promise<MetricsResponse> {
  return fetchJson(`/api/metrics/query_range?period=${period}`)
}

export async function getFailureAnalytics(
  period: Period,
  repo = '',
): Promise<FailureAnalyticsResponse> {
  return fetchJson(`/api/analytics/failures?period=${period}${repoParam(repo)}`)
}

export async function getLabelDemand(
  period: Period,
  repo = '',
): Promise<LabelDemandResponse> {
  return fetchJson(`/api/analytics/labels?period=${period}${repoParam(repo)}`)
}

export async function getRepositories(): Promise<RepositoriesResponse> {
  return fetchJson('/api/repositories')
}

export function getCheckRunOptions(signal?: AbortSignal): Promise<CheckRunOptions> {
  return fetchJson('/api/external-checks/options', signal)
}

export function getCheckRunStates(query: CheckRunQuery, signal?: AbortSignal): Promise<CheckRunStatesResponse> {
  const params = new URLSearchParams({
    repository_id: query.repositoryId,
    app_id: query.appId,
    status: query.status,
    before_id: query.beforeId,
    include_native: String(query.includeNative),
    limit: '25',
  })
  return fetchJson('/api/external-checks?' + params.toString(), signal)
}

export function getCommitStatusStates(query: CommitStatusQuery, signal?: AbortSignal): Promise<CommitStatusStatesResponse> {
  const params = new URLSearchParams({
    repository_id: query.repositoryId,
    context: query.context,
    state: query.state,
    before_id: query.beforeId,
    limit: '25',
  })
  return fetchJson('/api/commit-statuses?' + params.toString(), signal)
}
