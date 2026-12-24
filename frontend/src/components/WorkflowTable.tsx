import { useState, useCallback, useReducer, useRef, useEffect } from 'react'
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

function RunRow({ run, refresh, connected, expanded, onToggle }: {
  run: WorkflowRun; refresh: number; connected: boolean; expanded: boolean; onToggle: (removesFocus: boolean) => void
}) {
  const detailsRef = useRef<HTMLTableRowElement>(null)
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
  useQueuedRefresh(expanded, load, refresh, connected, run.run_attempt ?? 0, { refreshOnDisconnect: false })

  return (
    <>
      <tr
        className="cursor-pointer border-t border-gray-800 transition-colors hover:bg-gray-800/50"
        onClick={() => onToggle(expanded && (detailsRef.current?.contains(document.activeElement) ?? false))}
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
        <tr ref={detailsRef}>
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

type TableState = {
  page: number
  pagination?: WorkflowRunsResponse['pagination']
  runs: WorkflowRun[] | null
  pending: WorkflowRunsResponse | null
  failed: boolean
  expanded: ReadonlySet<number>
  focused: boolean
  pointerHeld: boolean
}

type TableAction =
  | { type: 'success'; page: number; response: WorkflowRunsResponse; focused: boolean }
  | { type: 'failure'; page: number }
  | { type: 'navigate'; offset: number }
  | { type: 'toggle'; id: number; focused: boolean }
  | { type: 'focus'; focused: boolean }
  | { type: 'pointer'; held: boolean; focused: boolean }

const initialTable: TableState = {
  page: 1, runs: null, pending: null, failed: false, expanded: new Set<number>(), focused: false, pointerHeld: false,
}

function navigate(state: TableState, page: number): TableState {
  return { ...initialTable, page, pagination: state.pagination }
}

function inspecting(state: TableState): boolean {
  return state.expanded.size > 0 || state.focused || state.pointerHeld
}

function applyLatest(state: TableState, response: WorkflowRunsResponse): TableState {
  const lastPage = Math.max(1, response.pagination.total_pages)
  if (state.page > lastPage) {
    return navigate({ ...state, pagination: response.pagination }, lastPage)
  }
  return {
    ...state, pagination: response.pagination, runs: response.workflow_runs ?? [], pending: null,
  }
}

function releaseInspection(state: TableState): TableState {
  return inspecting(state) || !state.pending ? state : applyLatest(state, state.pending)
}

function tableReducer(state: TableState, action: TableAction): TableState {
  switch (action.type) {
    case 'success': {
      if (state.page !== action.page) return state
      const { response } = action
      const current = { ...state, pagination: response.pagination, failed: false, focused: action.focused }
      if (!inspecting(current) || !state.runs) return applyLatest(current, response)
      const nextRuns = response.workflow_runs ?? []
      const membershipChanged = state.runs.length !== nextRuns.length ||
        state.runs.some((run, index) => run.id !== nextRuns[index].id)
      if (!membershipChanged && state.page <= Math.max(1, response.pagination.total_pages)) {
        return applyLatest(current, response)
      }
      // Hold only the displayed membership/order while inspecting. Rows still
      // present receive new data; missing rows retain their last observation.
      // Keep ingesting refreshes, replacing the single pending results page.
      const latestByID = new Map(nextRuns.map(run => [run.id, run]))
      return { ...current, runs: state.runs.map(run => latestByID.get(run.id) ?? run), pending: response }
    }
    case 'failure':
      return state.page === action.page ? { ...state, failed: true } : state
    case 'navigate': {
      // User-initiated navigation is never blocked by inspection.
      const page = state.page + action.offset
      const lastPage = Math.max(1, state.pagination?.total_pages ?? 1)
      if (page < 1 || (action.offset > 0 && page > lastPage)) return state
      return navigate(state, page)
    }
    case 'toggle': {
      const expanded = new Set(state.expanded)
      if (expanded.has(action.id)) expanded.delete(action.id)
      else expanded.add(action.id)
      return releaseInspection({ ...state, expanded, focused: action.focused })
    }
    case 'focus':
      return action.focused === state.focused ? state : releaseInspection({ ...state, focused: action.focused })
    case 'pointer':
      return releaseInspection({ ...state, pointerHeld: action.held, focused: action.focused })
  }
}

type WorkflowTableProps = {
  ready: boolean; refreshSignal: number; repo: string; status: string; connected?: boolean
}

export function WorkflowTable(props: WorkflowTableProps) {
  // An intentional filter change ends inspection and starts at page one.
  return <WorkflowTableScope key={JSON.stringify([props.repo, props.status])} {...props} />
}

type InspectionGesture = {
  pointerId: number | null // null for a mouse-only event sequence
  awaitingClick: boolean
  timer?: ReturnType<typeof setTimeout>
}

// Leave time for the click that normally follows an up event, including a
// synthesized touch click. A missing click or lost gesture cannot hold rows
// permanently.
const POINTER_CLICK_GRACE_MS = 500
const POINTER_WATCHDOG_MS = 30_000

function WorkflowTableScope({ ready, refreshSignal, repo, status, connected = false }: WorkflowTableProps) {
  const tbodyRef = useRef<HTMLTableSectionElement>(null)
  const [state, dispatch] = useReducer(tableReducer, initialTable)
  const { page, pagination, runs, failed, pending, expanded } = state
  const gestureRef = useRef<InspectionGesture | null>(null)

  const releasePointer = useCallback(() => {
    const gesture = gestureRef.current
    if (!gesture) return
    clearTimeout(gesture.timer)
    gestureRef.current = null
    dispatch({ type: 'pointer', held: false, focused: tbodyRef.current?.contains(document.activeElement) ?? false })
  }, [])

  const schedulePointerRelease = useCallback((delay: number) => {
    const gesture = gestureRef.current
    if (!gesture) return
    clearTimeout(gesture.timer)
    gesture.timer = setTimeout(() => {
      if (gestureRef.current === gesture) releasePointer()
    }, delay)
  }, [releasePointer])

  const beginPointer = (pointerId: number | null) => {
    const previous = gestureRef.current
    // Modern browsers follow pointer-down with a compatibility mouse-down.
    // Do not turn that one gesture into two separate holds.
    if (pointerId === null && previous && previous.pointerId !== null) return
    clearTimeout(previous?.timer)
    gestureRef.current = { pointerId, awaitingClick: false }
    dispatch({ type: 'pointer', held: true, focused: tbodyRef.current?.contains(document.activeElement) ?? false })
    schedulePointerRelease(POINTER_WATCHDOG_MS)
  }

  useEffect(() => {
    const inside = (target: EventTarget | null) => target instanceof Node && !!tbodyRef.current?.contains(target)
    const finish = (target: EventTarget | null) => {
      const gesture = gestureRef.current
      if (!gesture) return
      if (!inside(target)) {
        releasePointer()
      } else {
        gesture.awaitingClick = true
        schedulePointerRelease(POINTER_CLICK_GRACE_MS)
      }
    }
    const pointerUp = (event: PointerEvent) => {
      if (gestureRef.current?.pointerId === event.pointerId) finish(event.target)
    }
    const mouseUp = (event: MouseEvent) => {
      if (gestureRef.current?.pointerId === null && event.button === 0) finish(event.target)
    }
    const pointerCancel = (event: PointerEvent) => {
      if (gestureRef.current?.pointerId === event.pointerId) releasePointer()
    }
    const lostCapture = (event: PointerEvent) => {
      const gesture = gestureRef.current
      // Normal implicit capture release follows pointer-up; don't release
      // the hold before the click has been delivered in that case.
      if (gesture?.pointerId === event.pointerId && !gesture.awaitingClick) releasePointer()
    }
    const click = () => {
      // Capture sees clicks even when a nested link stops propagation. Release
      // after the DOM click dispatch, so row onClick can toggle expansion first.
      if (gestureRef.current?.awaitingClick) schedulePointerRelease(0)
    }
    const outsideDown = (event: Event) => {
      if (!inside(event.target)) releasePointer()
    }
    const hidden = () => { if (document.hidden) releasePointer() }
    document.addEventListener('pointerup', pointerUp, true)
    document.addEventListener('mouseup', mouseUp, true)
    document.addEventListener('pointercancel', pointerCancel, true)
    document.addEventListener('lostpointercapture', lostCapture, true)
    document.addEventListener('click', click, true)
    document.addEventListener('pointerdown', outsideDown, true)
    document.addEventListener('mousedown', outsideDown, true)
    document.addEventListener('visibilitychange', hidden)
    window.addEventListener('blur', releasePointer)
    return () => {
      document.removeEventListener('pointerup', pointerUp, true)
      document.removeEventListener('mouseup', mouseUp, true)
      document.removeEventListener('pointercancel', pointerCancel, true)
      document.removeEventListener('lostpointercapture', lostCapture, true)
      document.removeEventListener('click', click, true)
      document.removeEventListener('pointerdown', outsideDown, true)
      document.removeEventListener('mousedown', outsideDown, true)
      document.removeEventListener('visibilitychange', hidden)
      window.removeEventListener('blur', releasePointer)
      clearTimeout(gestureRef.current?.timer)
      gestureRef.current = null
    }
  }, [releasePointer, schedulePointerRelease])

  const load = useCallback(async (signal: AbortSignal) => {
    try {
      const response = await getWorkflowRuns(page, 15, repo, status, signal)
      if (signal.aborted) return
      // Focus removal (e.g. by a nested jobs refresh) may not emit a
      // blur event. Observe the actual DOM before deciding to retain rows.
      dispatch({ type: 'success', page, response, focused: tbodyRef.current?.contains(document.activeElement) ?? false })
    } catch (err) {
      if (signal.aborted) return
      console.error('Failed to load workflow runs', err)
      dispatch({ type: 'failure', page })
    }
  }, [page, repo, status])

  useQueuedRefresh(ready, load, refreshSignal, connected, 0, { refreshOnDisconnect: false })

  const loading = runs === null && !failed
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
              onClick={() => dispatch({ type: 'navigate', offset: -1 })}
              className="rounded-md px-3 py-2 text-xs text-gray-400 hover:bg-gray-800 disabled:opacity-30 disabled:cursor-not-allowed"
            >
              Previous
            </button>
            <span className="px-2 text-xs text-gray-500">
              {page} / {totalPages}
            </span>
            <button
              disabled={page >= totalPages}
              onClick={() => dispatch({ type: 'navigate', offset: 1 })}
              className="rounded-md px-3 py-2 text-xs text-gray-400 hover:bg-gray-800 disabled:opacity-30 disabled:cursor-not-allowed"
            >
              Next
            </button>
          </div>
        )}
      </div>

      {pending && (
        <p role="status" className="mb-2 text-xs text-gray-400">
          Keeping inspected workflow rows in place. Some rows may be from the previous results.
          Collapse open runs and move focus outside the table to show the latest results.
        </p>
      )}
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
          <tbody
            ref={tbodyRef}
            onPointerDownCapture={event => {
              if (event.isPrimary && event.button === 0) beginPointer(event.pointerId)
            }}
            onMouseDownCapture={event => {
              if (event.button === 0) beginPointer(null)
            }}
            onFocus={() => dispatch({ type: 'focus', focused: true })}
            onBlur={(event) => {
              if (!event.currentTarget.contains(event.relatedTarget)) dispatch({ type: 'focus', focused: false })
            }}
          >
            {loading ? (
              <tr>
                <td colSpan={8} className="py-12 text-center">
                  <Loader2 className="mx-auto h-6 w-6 animate-spin text-gray-500" />
                </td>
              </tr>
            ) : runs === null ? null : runs.length === 0 ? (
              <tr>
                <td colSpan={8} className="py-12 text-center text-sm text-gray-600">
                  No workflow runs found
                </td>
              </tr>
            ) : (
              runs.map(run => <RunRow key={run.id} run={run} refresh={refreshSignal} connected={connected}
                expanded={expanded.has(run.id)} onToggle={removesFocus => dispatch({
                  type: 'toggle', id: run.id,
                  focused: !removesFocus && (tbodyRef.current?.contains(document.activeElement) ?? false),
                })} />)
            )}
          </tbody>
        </table>
        </div>
      </div>
    </div>
  )
}
