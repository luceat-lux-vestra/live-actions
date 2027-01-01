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
  ExternalCheckVerificationResponse,
  CheckRunQuery,
  CommitStatusQuery,
  CommitStatusStatesResponse,
  ReviewActivityResponse,
  ExternalCheckSummary,
  CurrentPRSummary,
  ExternalCheckHistory,
  CommitStatusSummary,
  ReviewActivitySummary,
} from './types'
import { decodeCurrentPR } from './currentPR'

// End-to-end budget for a JSON request, including CSRF recovery and body
// consumption. The shared CSRF flight also has its own independent budget.
const requestTimeoutMs = 15_000

let csrfToken: string | null = null

interface CsrfRefresh {
  controller: AbortController
  promise: Promise<void>
  waiters: number
}

let activeRefresh: CsrfRefresh | null = null

function abortError(): DOMException {
  return new DOMException('Request aborted', 'AbortError')
}

// Race cancellation against the entire operation, even if a transport or
// body reader fails to settle after abort. Late results are never published.
async function withRequestDeadline<T>(
  parent: AbortSignal | undefined,
  run: (signal: AbortSignal) => Promise<T>,
): Promise<T> {
  if (parent?.aborted) throw abortError()
  const controller = new AbortController()
  const signal = controller.signal
  const cancel = () => controller.abort(abortError())
  parent?.addEventListener('abort', cancel, { once: true })
  const timer = setTimeout(() => {
    controller.abort(new DOMException('Request deadline exceeded', 'TimeoutError'))
  }, requestTimeoutMs)
  let onAbort: (() => void) | undefined
  try {
    return await new Promise<T>((resolve, reject) => {
      onAbort = () => reject(signal.reason)
      signal.addEventListener('abort', onAbort, { once: true })
      if (parent?.aborted) {
        cancel()
        return
      }
      run(signal).then(resolve, reject)
    })
  } finally {
    clearTimeout(timer)
    if (onAbort) signal.removeEventListener('abort', onAbort)
    parent?.removeEventListener('abort', cancel)
  }
}

const getCsrfToken = (): string | null => {
  return csrfToken
}

// Fetch /api/csrf to get the CSRF token and set the cookie
export const initCsrf = async (): Promise<void> => {
  if (getCsrfToken()) return
  await refreshCsrf()
}

async function fetchCsrfToken(signal: AbortSignal): Promise<void> {
  try {
    const res = await fetch('/api/csrf', { credentials: 'same-origin', signal })
    if (!res.ok || signal.aborted) return
    const data = await res.json()
    if (!signal.aborted && typeof data?.token === 'string' && data.token) csrfToken = data.token
  } catch {
    // Non-fatal: API calls will fail with 403 if CSRF is missing
  }
}

// Callers wait independently. Only the last departing waiter may cancel
// the shared fetch, so a filter change cannot cancel another caller's retry.
async function waitForRefresh(refresh: CsrfRefresh, signal?: AbortSignal): Promise<void> {
  refresh.waiters++
  let onAbort: (() => void) | undefined
  try {
    if (!signal) {
      await refresh.promise
    } else {
      await new Promise<void>((resolve, reject) => {
        onAbort = () => reject(abortError())
        signal.addEventListener('abort', onAbort, { once: true })
        refresh.promise.then(resolve, reject)
        if (signal.aborted) onAbort()
      })
    }
  } finally {
    if (onAbort) signal?.removeEventListener('abort', onAbort)
    refresh.waiters--
    if (activeRefresh === refresh && refresh.waiters === 0) refresh.controller.abort()
  }
}

// Coalesce concurrent refreshes, including init. A delayed 403 for a token
// already replaced by another request does not need another cookie rotation.
async function refreshCsrf(signal?: AbortSignal, rejectedToken?: string | null): Promise<void> {
  if (signal?.aborted) throw abortError()
  // Let a cancelled fetch settle before starting another cookie rotation.
  while (activeRefresh?.controller.signal.aborted) {
    await waitForRefresh(activeRefresh, signal)
  }
  if (signal?.aborted) throw abortError()
  if (!activeRefresh) {
    if (rejectedToken !== undefined && rejectedToken !== csrfToken) return
    const controller = new AbortController()
    const refresh: CsrfRefresh = {
      controller,
      waiters: 0,
      promise: withRequestDeadline(controller.signal, fetchCsrfToken).catch(() => {
        // Failed or cancelled refreshes must not prevent a later flight.
      }).finally(() => {
        if (activeRefresh === refresh) activeRefresh = null
      }),
    }
    activeRefresh = refresh
  }
  await waitForRefresh(activeRefresh, signal)
}

const headers = (): Record<string, string> => {
  const csrf = getCsrfToken()
  const requestHeaders: Record<string, string> = { 'Content-Type': 'application/json' }
  if (csrf) requestHeaders['X-CSRF-Token'] = csrf
  return requestHeaders
}

async function fetchJson<T>(url: string, signal?: AbortSignal): Promise<T> {
  return withRequestDeadline(signal, (requestSignal) => fetchJsonWithinDeadline<T>(url, requestSignal))
}

class HttpError extends Error {
  constructor(readonly status: number, statusText: string) {
    super(`${status} ${statusText}`)
  }
}

async function fetchJsonWithinDeadline<T>(url: string, signal: AbortSignal): Promise<T> {
  const requestToken = getCsrfToken()
  const res = await fetch(url, {
    headers: headers(),
    credentials: 'same-origin',
    signal,
  })
  if (signal.aborted) throw signal.reason
  if (res.status === 403) {
    // CSRF token may be stale after server restart — refresh and retry once
    await refreshCsrf(signal, requestToken)
    if (signal.aborted) throw signal.reason
    const retry = await fetch(url, {
      headers: headers(),
      credentials: 'same-origin',
      signal,
    })
    if (signal.aborted) throw signal.reason
    if (!retry.ok) throw new HttpError(retry.status, retry.statusText)
    return retry.json()
  }
  if (!res.ok) throw new HttpError(res.status, res.statusText)
  return res.json()
}

const repoParam = (repo: string): string => {
  return repo ? `&repo=${encodeURIComponent(repo)}` : ''
}

export async function getWorkflowRuns(
  page = 1,
  limit = 25,
  repo = '',
  status = '',
  signal?: AbortSignal,
): Promise<WorkflowRunsResponse> {
  const statusParam = status ? `&status=${encodeURIComponent(status)}` : ''
  return fetchJson(`/api/workflow-runs?page=${page}&limit=${limit}${repoParam(repo)}${statusParam}`, signal)
}

export async function getWorkflowJobs(
  runId: number,
  signal?: AbortSignal,
): Promise<WorkflowJobsResponse> {
  try {
    return await fetchJson(`/api/workflow-jobs/${runId}`, signal)
  } catch (err) {
    // The native jobs endpoint deliberately returns 404 for an empty list.
    if (err instanceof HttpError && err.status === 404) return { workflow_jobs: [] }
    throw err
  }
}

export const getMetrics = async (period: Period, signal?: AbortSignal): Promise<MetricsResponse> => {
  return await fetchJson(`/api/metrics/query_range?period=${period}`, signal)
}

export const getFailureAnalytics = async (
  period: Period,
  repo = '',
  signal?: AbortSignal,
): Promise<FailureAnalyticsResponse> => {
  return await fetchJson(`/api/analytics/failures?period=${period}${repoParam(repo)}`, signal)
}

export const getLabelDemand = async (
  period: Period,
  repo = '',
  signal?: AbortSignal,
): Promise<LabelDemandResponse> => {
  return await fetchJson(`/api/analytics/labels?period=${period}${repoParam(repo)}`, signal)
}

export const getRepositories = async (): Promise<RepositoriesResponse> => {
  return await fetchJson('/api/repositories')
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

/** Reads the local retained API snapshot. It never requests a provider review. */
export async function getExternalCheckVerification(repositoryId: number, checkRunId: number, signal?: AbortSignal): Promise<ExternalCheckVerificationResponse> {
  if (!Number.isSafeInteger(repositoryId) || !Number.isSafeInteger(checkRunId) || repositoryId <= 0 || checkRunId <= 0) {
    throw new Error('Invalid check identity.')
  }
  return fetchJson(`/api/external-checks/${repositoryId}/${checkRunId}/verification`, signal)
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

export function getReviewActivity(beforeId: string, signal?: AbortSignal): Promise<ReviewActivityResponse> {
  const params = new URLSearchParams({ before_id: beforeId, limit: '25' })
  return fetchJson('/api/review-activity?' + params.toString(), signal)
}

export function getExternalCheckSummary(repositoryId: string, appId: string, includeNative: boolean, signal?: AbortSignal): Promise<ExternalCheckSummary> {
  const params = new URLSearchParams({
    repository_id: repositoryId, app_id: appId, include_native: String(includeNative),
  })
  return fetchJson('/api/external-checks/summary?' + params.toString(), signal)
}

/** Read the separate local projection; no browser request starts a GitHub sweep. */
export async function getCurrentPRSummary(repositoryId: string, appId: string, includeNative: boolean, signal?: AbortSignal): Promise<CurrentPRSummary> {
  const params = new URLSearchParams({ repository_id: repositoryId, app_id: appId, include_native: String(includeNative) })
  return decodeCurrentPR(await fetchJson<unknown>('/api/external-checks/current-prs?' + params.toString(), signal))
}

export function getExternalCheckHistory(repositoryId: string, appId: string, includeNative: boolean, period: Period, signal?: AbortSignal): Promise<ExternalCheckHistory> {
  const params = new URLSearchParams({
    repository_id: repositoryId, app_id: appId, include_native: String(includeNative), period,
  })
  return fetchJson('/api/external-checks/history?' + params.toString(), signal)
}

export function getCommitStatusSummary(repositoryId: string, contextName: string, signal?: AbortSignal): Promise<CommitStatusSummary> {
  return fetchJson('/api/commit-statuses/summary?' + new URLSearchParams({ repository_id: repositoryId, context: contextName }).toString(), signal)
}

export function getReviewActivitySummary(signal?: AbortSignal): Promise<ReviewActivitySummary> {
  return fetchJson('/api/review-activity/summary', signal)
}
