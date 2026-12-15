import { useState, useCallback } from 'react'
import { ChevronDown, ChevronRight, ExternalLink, Loader2 } from 'lucide-react'
import { StatusBadge } from './StatusBadge'
import type { WorkflowRun, WorkflowJob, WorkflowRunsResponse } from '../api/types'
import { getWorkflowRuns, getWorkflowJobs } from '../api/client'
import { useQueuedRefresh } from '../hooks/useQueuedRefresh'
import { useClientClockLabel } from '../hooks/useClientClock'

const MAX_TEXT_LEN = 50
function truncate(text: string): string {
  return text.length > MAX_TEXT_LEN ? text.slice(0, MAX_TEXT_LEN) + '…' : text
}

function duration(now: number, start?: string, end?: string, status?: string): string {
  // Go serializes a missing time.Time as year one, not an empty string.
  // Never turn missing or contradictory timestamps into a runtime.
  const timestamp = (value?: string) => {
    if (!value || value.startsWith('0001-01-01T00:00:00')) return null
    const parsed = Date.parse(value)
    return Number.isFinite(parsed) ? parsed : null
  }
  const s = timestamp(start)
  const e = status === 'in_progress' ? now : timestamp(end)
  if (s === null || e === null || e < s) return '-'
  const ms = e - s
  if (ms < 1000) return '< 1s'
  const sec = Math.floor(ms / 1000)
  if (sec < 60) return `${sec}s`
  const min = Math.floor(sec / 60)
  const remSec = sec % 60
  if (min < 60) return `${min}m ${remSec}s`
  const hr = Math.floor(min / 60)
  return `${hr}h ${min % 60}m`
}

function relativeTime(now: number, dateStr: string): string {
  const then = Date.parse(dateStr)
  if (!Number.isFinite(then) || dateStr.startsWith('0001-01-01T00:00:00')) return '-'
  const diffMs = now - then
  const seconds = Math.floor(diffMs / 1000)
  if (seconds < 60) return 'just now'
  const minutes = Math.floor(seconds / 60)
  if (minutes < 60) return `${minutes}m ago`
  const hours = Math.floor(minutes / 60)
  if (hours < 24) return `${hours}h ago`
  const days = Math.floor(hours / 24)
  return `${days}d ago`
}

function DurationLabel({ start, end, status }: { start?: string; end?: string; status: string }) {
  return <>{useClientClockLabel(now => duration(now, start, end, status), status === 'in_progress')}</>
}

function CreatedLabel({ date }: { date: string }) {
  return <>{useClientClockLabel(now => relativeTime(now, date), true)}</>
}

function JobRow({ job, currentAttempt }: { job: WorkflowJob; currentAttempt?: number }) {
  return (
    <tr className="border-t border-gray-800/50 hover:bg-gray-800/30">
      <td className="py-2 pl-10 pr-3 text-sm">
        {job.html_url ? (
          <a
            href={job.html_url}
            target="_blank"
            rel="noopener noreferrer"
            onClick={(e) => e.stopPropagation()}
            className="text-indigo-400 hover:text-indigo-300"
          >
            {truncate(job.name)}
          </a>
        ) : (
          <span className="text-gray-300">{truncate(job.name)}</span>
        )}
      </td>
      <td className="py-2 px-3 text-xs text-gray-400">
        {job.run_attempt ? 'Attempt ' + job.run_attempt : 'Unknown attempt'}
        {!!currentAttempt && !!job.run_attempt && job.run_attempt < currentAttempt && <div>Earlier attempt</div>}
        {!!currentAttempt && job.run_attempt === currentAttempt && <div>Current attempt</div>}
        {!!currentAttempt && !!job.run_attempt && job.run_attempt > currentAttempt && <div>Newer job evidence</div>}
      </td>
      <td className="py-2 px-3">
        <StatusBadge status={job.status} conclusion={job.conclusion} />
      </td>
      <td className="py-2 px-3">
        <div className="flex flex-wrap gap-1">
          {job.labels?.map((label) => (
            <span
              key={label}
              className="inline-block rounded-md bg-gray-800 px-2 py-0.5 text-xs text-gray-400"
            >
              {label}
            </span>
          )) || <span className="text-gray-600">-</span>}
        </div>
      </td>
      <td className="py-2 px-3 text-sm tabular-nums text-gray-400">
        <DurationLabel start={job.started_at} end={job.completed_at} status={job.status} />
      </td>
    </tr>
  )
}

function RunRow({ run, refresh, connected }: { run: WorkflowRun; refresh: number; connected: boolean }) {
  const [expanded, setExpanded] = useState(false)
  const [jobs, setJobs] = useState<WorkflowJob[] | null>(null)
  const [failed, setFailed] = useState(false)

  const load = useCallback(async (signal: AbortSignal) => {
    try {
      const response = await getWorkflowJobs(run.id, signal)
      if (signal.aborted) return
      setJobs(response.workflow_jobs ?? [])
      setFailed(false)
    } catch (err) {
      if (signal.aborted) return
      console.error('Failed to load jobs', err)
      setFailed(true)
    }
  }, [run.id])
  useQueuedRefresh(expanded, load, refresh, connected, 0, {
    refreshOnDisconnect: false,
    generationKey: run.run_attempt ?? 0,
  })

  return (
    <>
      <tr
        className="cursor-pointer border-t border-gray-800 transition-colors hover:bg-gray-800/50"
        onClick={() => setExpanded((e) => !e)}
      >
        <td className="w-8 py-3 pl-4 pr-1 text-gray-500">
          {expanded ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
        </td>
        <td className="py-3 px-3 text-sm">
          <a
            href={run.html_url}
            target="_blank"
            rel="noopener noreferrer"
            onClick={(e) => e.stopPropagation()}
            className="inline-flex items-center gap-1 text-indigo-400 hover:text-indigo-300"
          >
            #{run.id}
            <ExternalLink className="h-3 w-3" />
          </a>
          {!!run.run_attempt && <div className="text-xs text-gray-500">Attempt {run.run_attempt}</div>}
        </td>
        <td className="py-3 px-3 text-sm text-gray-200" title={run.name}>
          {truncate(run.name)}
        </td>
        <td className="py-3 px-3 text-sm text-gray-500">
          {run.repository_name}
        </td>
        <td className="py-3 px-3 text-sm text-gray-400" title={run.display_title}>
          {truncate(run.display_title)}
        </td>
        <td className="py-3 px-3">
          <StatusBadge status={run.status} conclusion={run.conclusion} />
        </td>
        <td className="py-3 px-3 text-sm tabular-nums text-gray-400">
          <DurationLabel start={run.run_started_at} end={run.updated_at} status={run.status} />
        </td>
        <td className="py-3 px-3 text-sm text-gray-500">
          <CreatedLabel date={run.created_at} />
        </td>
      </tr>
      {expanded && (
        <tr>
          <td colSpan={8} className="p-0">
            {failed && (
              <div role="status" className="px-10 py-2 text-xs text-amber-400">
                Could not refresh jobs. Retrying automatically.
              </div>
            )}
            {jobs === null && !failed ? (
              <div className="flex items-center justify-center py-6">
                <Loader2 className="h-5 w-5 animate-spin text-gray-500" />
              </div>
            ) : jobs === null ? null : jobs.length === 0 ? (
              <div className="py-4 text-center text-sm text-gray-600">
                No jobs found
              </div>
            ) : (
              <table className="w-full">
                <thead>
                  <tr className="text-xs text-gray-500">
                    <th className="py-2 pl-10 pr-3 text-left font-medium">Job</th>
                    <th className="py-2 px-3 text-left font-medium">Attempt</th>
                    <th className="py-2 px-3 text-left font-medium">Status</th>
                    <th className="py-2 px-3 text-left font-medium">Runner</th>
                    <th className="py-2 px-3 text-left font-medium">Duration</th>
                  </tr>
                </thead>
                <tbody>
                  {jobs.map((j) => (
                    <JobRow key={j.id} job={j} currentAttempt={run.run_attempt} />
                  ))}
                </tbody>
              </table>
            )}
          </td>
        </tr>
      )}
    </>
  )
}

export function WorkflowTable({ ready, refreshSignal, repo, status, connected = false }: {
  ready: boolean; refreshSignal: number; repo: string; status: string; connected?: boolean
}) {
  const [page, setPage] = useState(1)
  const scopeKey = JSON.stringify([repo, status])
  const queryKey = JSON.stringify([page, repo, status])
  const [snapshot, setSnapshot] = useState<{
    key: string; data: WorkflowRunsResponse
  } | null>(null)
  const [pageInfo, setPageInfo] = useState<{
    scope: string; pagination: WorkflowRunsResponse['pagination']
  } | null>(null)
  const [failedKey, setFailedKey] = useState<string | null>(null)

  const load = useCallback(async (signal: AbortSignal) => {
    try {
      const response = await getWorkflowRuns(page, 15, repo, status, signal)
      if (signal.aborted) return
      // Even an out-of-range successful response has authoritative
      // navigation metadata for this filter scope.
      setPageInfo({ scope: scopeKey, pagination: response.pagination })
      setFailedKey(null)
      const lastPage = Math.max(1, response.pagination.total_pages)
      if (page > lastPage) {
        setPage(lastPage)
        return
      }
      setSnapshot({ key: queryKey, data: response })
    } catch (err) {
      if (signal.aborted) return
      console.error('Failed to load workflow runs', err)
      setFailedKey(queryKey)
    }
  }, [page, repo, status, queryKey, scopeKey])

  useQueuedRefresh(ready, load, refreshSignal, connected, 0, { refreshOnDisconnect: false })

  const current = snapshot?.key === queryKey ? snapshot : null
  const runs = current?.data?.workflow_runs ?? []
  const pagination = pageInfo?.scope === scopeKey ? pageInfo.pagination : undefined
  const failed = failedKey === queryKey
  const loading = !current?.data && !failed
  const totalPages = pagination?.total_pages ?? 1

  return (
    <div>
      <div className="mb-3 flex items-center justify-between">
        <h3 className="text-sm font-semibold text-gray-200">
          Recent Workflow Runs
          {pagination && (
            <span className="ml-2 text-xs font-normal text-gray-500">
              {pagination.total_count} total
            </span>
          )}
        </h3>
        {(totalPages > 1 || page > 1) && (
          <div className="flex items-center gap-1">
            <button
              disabled={page <= 1}
              onClick={() => setPage((p) => p - 1)}
              className="rounded-md px-3 py-2 text-xs text-gray-400 hover:bg-gray-800 disabled:opacity-30 disabled:cursor-not-allowed"
            >
              Previous
            </button>
            <span className="px-2 text-xs text-gray-500">
              {page} / {totalPages}
            </span>
            <button
              disabled={page >= totalPages}
              onClick={() => setPage((p) => p + 1)}
              className="rounded-md px-3 py-2 text-xs text-gray-400 hover:bg-gray-800 disabled:opacity-30 disabled:cursor-not-allowed"
            >
              Next
            </button>
          </div>
        )}
      </div>

      {failed && (
        <p role="status" className="mb-2 text-xs text-amber-400">
          Could not refresh workflow runs. Retrying automatically.
        </p>
      )}
      <div className="overflow-hidden rounded-xl border border-gray-800 bg-gray-900">
        <div className="overflow-x-auto">
        <table className="w-full min-w-[760px] text-left">
          <thead>
            <tr className="border-b border-gray-800 bg-gray-800/40 text-xs font-medium text-gray-500 uppercase tracking-wider">
              <th className="w-8 py-3 pl-4 pr-1" />
              <th className="py-3 px-3">Build</th>
              <th className="py-3 px-3">Workflow</th>
              <th className="py-3 px-3">Repository</th>
              <th className="py-3 px-3">Title</th>
              <th className="py-3 px-3">Status</th>
              <th className="py-3 px-3">Duration</th>
              <th className="py-3 px-3">Created</th>
            </tr>
          </thead>
          <tbody>
            {loading ? (
              <tr>
                <td colSpan={8} className="py-12 text-center">
                  <Loader2 className="mx-auto h-6 w-6 animate-spin text-gray-500" />
                </td>
              </tr>
            ) : !current?.data ? null : runs.length === 0 ? (
              <tr>
                <td colSpan={8} className="py-12 text-center text-sm text-gray-600">
                  No workflow runs found
                </td>
              </tr>
            ) : (
              runs.map((run) => <RunRow key={run.id} run={run} refresh={refreshSignal} connected={connected} />)
            )}
          </tbody>
        </table>
        </div>
      </div>
    </div>
  )
}
