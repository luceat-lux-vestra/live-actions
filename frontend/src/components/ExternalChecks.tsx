import { useCallback, useState } from 'react'
import type { ReactNode } from 'react'
import { ExternalCheckVerification } from './ExternalCheckVerification'
import type { CheckVerificationTarget } from './ExternalCheckVerification'
import { CommitStatusOverview } from './ExternalEvidenceOverview'
import { ExternalActivityChart } from './ExternalActivityChart'
import { ReviewActivityPanel } from './ReviewActivityPanel'
import { useQueuedRefresh } from '../hooks/useQueuedRefresh'
import { useCurrentPRProjection } from '../hooks/useCurrentPRProjection'
import { CurrentPROverview, combinedCurrentOptions } from './CurrentPROverview'
import { externalView, useHashNavigation } from '../hooks/useHashNavigation'
import type { ActivitySource, CheckRunsView, CommitStatusesView, ExternalView } from '../hooks/useHashNavigation'
import { getCheckRunOptions, getCheckRunStates, getCommitStatusStates, getExternalCheckSummary } from '../api/client'
import type { CurrentIdentityOption, CheckRunOptions, CheckRunState, CommitStatusState, ExternalActiveCheck, ExternalCurrentCheckSummary, ExternalCheckSummary } from '../api/types'

// Match the API's Unicode code-point limit (HTML maxLength counts UTF-16).
const contextCharacterLimit = 512
const nativeStateCharacterLimit = 128

function exceedsCharacterLimit(value: string, limit: number): boolean {
  return Array.from(value).length > limit
}

const emptyOptions: CheckRunOptions = { repositories: [], providers: [], truncated: false }
const filterClass = 'rounded-lg border border-gray-700 bg-gray-800 px-3 py-2 text-sm text-gray-200'
const buttonClass = 'rounded-lg border border-gray-700 px-3 py-2 text-sm text-gray-200 disabled:opacity-40'

const allowedCheckProtocols = new Set(['https:', 'http:'])

function safeCheckURL(value: string | null): string | undefined {
  if (!value) return undefined
  try {
    const url = new URL(value)
    if (!allowedCheckProtocols.has(url.protocol)) return undefined
    if (url.username || url.password) return undefined
    return url.href
  } catch {
    // Invalid or relative links are not rendered.
    return undefined
  }
}

function CheckLink({ link, name }: { link?: string; name: string }) {
  return link
    ? <a href={link} target="_blank" rel="noopener noreferrer" className="text-indigo-400 hover:underline">{name}</a>
    : <span>{name}</span>
}

function checkProvider(app: CheckRunState['observation']['event']['check_run']['app']): string {
  if (app?.name) return app.name
  if (app?.slug) return app.slug
  return app?.id ? `App #${app.id}` : 'Unidentified provider'
}

function formatTimestamp(value: string | null, fallback: string) {
  return value ? new Date(value).toLocaleString() : fallback
}

function ObservedState({ state }: { state: CheckRunState }) {
  const run = state.observation.event.check_run
  const nativeConclusion = run.conclusion.replace(/_/g, ' ')
  return (
    <td className="px-3 py-3">
      <div>{run.status.replace(/_/g, ' ')}</div>
      {nativeConclusion && <div className="text-xs text-gray-400">{nativeConclusion}</div>}
      {state.ordering_uncertain && <div className="text-xs text-amber-400">Ordering uncertain</div>}
    </td>
  )
}

function CheckRow({ state, verification }: { state: CheckRunState; verification: ReactNode }) {
  const { repository, check_run: run } = state.observation.event
  const link = safeCheckURL(run.details_url) ?? safeCheckURL(run.html_url)
  return (
    <tr className="border-t border-gray-800 align-top">
      <td className="px-3 py-3">
        <CheckLink link={link} name={run.name} />
        <div className="mt-1 text-xs text-gray-500">{repository.full_name} · {run.head_sha.slice(0, 8)}</div>
        {run.pull_requests?.map((pr) => (
          <span key={`${pr.base.repo.id}:${pr.number}`} className="mr-2 text-xs text-gray-400">{pr.base.repo.full_name} #{pr.number}</span>
        ))}
      </td>
      <td className="px-3 py-3">{checkProvider(run.app)}</td>
      <ObservedState state={state} />
      <td className="px-3 py-3 text-xs text-gray-400">{formatTimestamp(run.started_at, 'Unknown')}</td>
      <td className="px-3 py-3 text-xs text-gray-400">{formatTimestamp(run.completed_at, '—')}</td>
      <td className="px-3 py-3 text-xs text-gray-400">{new Date(state.last_received_at).toLocaleString()}</td>
      <td className="px-3 py-3">{verification}</td>
    </tr>
  )
}

function FilterSelect({ label, value, options, onChange }: {
  label: string
  value: string
  options: CurrentIdentityOption[]
  onChange: (value: string) => void
}) {
  return (
    <label className="flex flex-col gap-1 text-xs text-gray-400">
      {label}
      <select value={value} onChange={(e) => onChange(e.target.value)} className={filterClass}>
        <option value="0">All</option>
        {value !== '0' && !options.some((option) => option.id === value) && <option value={value}>ID {value}</option>}
        {options.map((option) => <option key={option.id} value={option.id}>{option.label} ({option.id})</option>)}
      </select>
    </label>
  )
}

interface LiveCheckProps {
  ready: boolean
  refreshSignal: number
  connected: boolean
}

type PageResult<T> = { key: string; data?: T; error?: string }
type SummaryResult = { key: string; data?: ExternalCheckSummary; error?: boolean }
type VerificationControl = (source: 'preview' | 'history', target: CheckVerificationTarget) => ReactNode

function useObservationPage<T>(
  { ready, refreshSignal, connected }: LiveCheckProps,
  key: string,
  fetchPage: (signal: AbortSignal) => Promise<T>,
  error: string,
) {
  const [retry, setRetry] = useState(0)
  const [options, setOptions] = useState(emptyOptions)
  const [optionsUnavailable, setOptionsUnavailable] = useState(false)
  const [result, setResult] = useState<PageResult<T> | null>(null)
  const load = useCallback(async (signal: AbortSignal) => {
    // Publish each outcome independently, but wait for the whole batch
    // before allowing a queued refresh to start.
    await Promise.allSettled([
      getCheckRunOptions(signal).then(
        (choices) => {
          if (signal.aborted) return
          setOptions(choices)
          setOptionsUnavailable(false)
        },
        () => {
          if (!signal.aborted) setOptionsUnavailable(true)
        },
      ),
      fetchPage(signal).then(
        (data) => {
          if (!signal.aborted) setResult({ key, data })
        },
        () => {
          if (!signal.aborted) setResult(previous => ({ key, data: previous?.key === key ? previous.data : undefined, error }))
        },
      ),
    ])
  }, [key, fetchPage, error])
  useQueuedRefresh(ready, load, refreshSignal, connected, retry)
  return { current: result?.key === key ? result : null, options, optionsUnavailable, retry: () => setRetry(value => value + 1) }
}

function useCheckSummary({ ready, refreshSignal, connected }: LiveCheckProps, repositoryId: string, appId: string, includeNative: boolean) {
  const [summary, setSummary] = useState<SummaryResult | null>(null)
  const [summaryRetry, setSummaryRetry] = useState(0)
  const summaryKey = JSON.stringify([repositoryId, appId, includeNative])
  // The full-scope aggregate is independent of history pagination and native
  // status filtering. Keep its own request generation and retry lifecycle.
  const loadSummary = useCallback(async (signal: AbortSignal) => {
    try {
      const data = await getExternalCheckSummary(repositoryId, appId, includeNative, signal)
      if (!signal.aborted) setSummary({ key: summaryKey, data })
    } catch {
      if (!signal.aborted) setSummary((previous) => ({ key: summaryKey, data: previous?.key === summaryKey ? previous.data : undefined, error: true }))
    }
  }, [repositoryId, appId, includeNative, summaryKey])

  useQueuedRefresh(ready, loadSummary, refreshSignal, connected, summaryRetry)

  return { currentSummary: summary?.key === summaryKey ? summary : null, retrySummary: () => setSummaryRetry(value => value + 1) }
}

function HistoryWarnings({ optionsUnavailable, truncated }: { optionsUnavailable: boolean; truncated: boolean }) {
  return <>
    {optionsUnavailable && <p role="status" className="text-xs text-amber-400">Filter choices could not be refreshed. Previously loaded choices remain available.</p>}
    {truncated && <p role="status" className="text-xs text-amber-400">Retained filter choices are limited to 500 per category.</p>}
  </>
}

function HistoryStatus({ current, loading, retry }: { current: PageResult<unknown> | null; loading: string; retry: () => void }) {
  if (!current) return <p role="status" className="text-sm text-gray-400">{loading}</p>
  if (!current.error) return null
  return (
    <div role="alert" className="text-sm text-gray-300">
      {current.error} {Boolean(current.data) && 'Showing last successful result.'} <button type="button" className={buttonClass} onClick={retry}>Retry</button>
    </div>
  )
}

function ReconciledChecks({ summary }: { summary: SummaryResult | null }) {
  const current: ExternalCurrentCheckSummary | undefined = summary?.error ? undefined : summary?.data?.current
  const unavailableMessage = summary?.error
    ? 'Could not refresh the API-reconciled counts. Current status is unknown.'
    : summary?.data
      ? 'API reconciliation is disabled or unavailable. Verified running and pending counts are unknown.'
      : 'Verified current counts unavailable.'
  return (
    <section aria-label="Verified GitHub API checks" className="space-y-2">
      <h2 className="text-sm font-semibold text-gray-200">Retained check reconciliation (GitHub API)</h2>
      <p className="text-xs text-gray-400">Reconciles retained nonterminal check identities with fresh GitHub API snapshots. Open-PR running and pending require verified current-head membership; separate scope-unproven counts confirm API status only. Pending is not running. Coverage is partial: a bounded quota-aware sweep uses up to 40 sequential HTTP dispatches, or up to ten when rate-limit evidence is unavailable; a shared quota reserve can reduce this further. API state is not a review provider heartbeat, and checks never observed locally are outside this count.</p>
      {current ? <>
        <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 xl:grid-cols-5">
          {([
            ['API running (open PR)', 'running', 'text-emerald-400'],
            ['API pending (open PR)', 'pending', 'text-amber-400'],
            ['API running (scope unproven)', 'running_scope_unproven', 'text-emerald-400'],
            ['API pending (scope unproven)', 'pending_scope_unproven', 'text-amber-400'],
            ['API completed', 'api_completed', 'text-gray-100'],
            ['Closed / superseded', 'obsolete', 'text-gray-300'],
            ['Expired terminal evidence', 'last_confirmed_terminal', 'text-gray-400'],
            ['Expired nonterminal evidence', 'last_confirmed_nonterminal', 'text-gray-400'],
            ['Expired obsolete evidence', 'last_confirmed_obsolete', 'text-gray-400'],
            ['Unverified', 'unverified', 'text-orange-400'],
          ] as const).map(([label, field, color]) => (
            <div key={field} className="rounded-xl border border-gray-800 bg-gray-900 p-4">
              <p className="text-xs uppercase tracking-wide text-gray-400">{label}</p>
              <p className={`mt-1 text-2xl font-semibold tabular-nums ${color}`}>{current[field] ?? '—'}</p>
            </div>
          ))}
        </div>
        <p className="text-xs text-gray-400">As of {new Date(current.as_of).toLocaleString()}; evidence expires after {Math.round(current.freshness_seconds / 60)} minutes. Unverified means missing or invalid exact-revision evidence, including legacy obsolete records without proven merge state. Scope unproven confirms status only, not open-PR membership. Expired evidence reports only the last confirmation, not current presence or absence of activity. A zero running count means none verified, not that no reviews are running. API completed repairs the current view only, not webhook history.</p>
      </> : <p className="text-xs text-amber-400">{unavailableMessage}</p>}
    </section>
  )
}

function ObservedCheckOverview({ summary, retry }: { summary: SummaryResult | null; retry: () => void }) {
  return (
    <section aria-label="Check overview" className="space-y-2">
      <h2 className="text-sm font-semibold text-gray-200">Observed webhook history</h2>
      <p className="text-xs text-gray-400">Retained check identities across the selected repository and provider, independent of table status and pagination. Stale nonterminal evidence has aged beyond the observation freshness policy: the latest webhook observation was nonterminal. It is not evidence that the check is still running; API reconciliation may independently report completion. Counts here are diagnostic history, not verified live execution totals.</p>
      <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 xl:grid-cols-5">
        {([
          ['Last observed running', 'running', 'text-gray-300'],
          ['Last observed pending', 'pending', 'text-gray-300'],
          ['Stale nonterminal evidence', 'stale', 'text-orange-400'],
          ['Unknown', 'unknown', 'text-gray-300'],
          ['Completed (retained)', 'completed', 'text-gray-100'],
        ] as const).map(([label, field, color]) => (
          <div key={field} className="rounded-xl border border-gray-800 bg-gray-900 p-4">
            <p className="text-xs uppercase tracking-wide text-gray-400">{label}</p>
            <p className={`mt-1 text-2xl font-semibold tabular-nums ${color}`}>{summary?.data?.[field] ?? '—'}</p>
          </div>
        ))}
      </div>
      {summary?.error && <p className="text-xs text-amber-400">Could not refresh check overview. {summary.data ? 'Showing the last successful result.' : 'Counts unavailable.'} <button type="button" className={buttonClass} onClick={retry}>Retry overview</button></p>}
      {summary?.data && [summary.data.running, summary.data.pending, summary.data.stale, summary.data.unknown, summary.data.completed].every((count) => count === 0) && <p className="text-xs text-gray-400">No retained check evidence in this scope.</p>}
    </section>
  )
}

function PreviewRow({ check, error, verification }: { check: ExternalActiveCheck; error?: boolean; verification: ReactNode }) {
  // Reconciliation errors retain observed history but hide stale current-API evidence.
  const currentCategory = error ? undefined : check.current_category
  const verifiedAt = error ? undefined : check.current_verified_at
  return (
    <tr className="border-t border-gray-800">
      <td className="px-3 py-3">{check.name}<div className="text-xs text-gray-500">{check.repository}</div></td>
      <td className="px-3 py-3">{check.provider}</td>
      <td className="px-3 py-3">{check.category}</td>
      <td className="px-3 py-3">{check.native_status.replace(/_/g, ' ')}</td>
      <td className="px-3 py-3">{currentCategory ? currentCategory.replace(/_/g, ' ') : '—'}{verifiedAt && <div className="text-xs text-gray-500">{new Date(verifiedAt).toLocaleString()}</div>}</td>
      <td className="px-3 py-3 text-xs text-gray-400">{formatTimestamp(check.started_at, 'Unknown')}</td>
      <td className="px-3 py-3 text-xs text-gray-400">{new Date(check.observed_at).toLocaleString()}</td>
      <td className="px-3 py-3">{verification}</td>
    </tr>
  )
}

function NonterminalPreview({ summary, verification }: { summary: SummaryResult | null; verification: VerificationControl }) {
  if (!summary?.data) return null
  const { data, error } = summary
  return (
    <section className="space-y-2" aria-label="Nonterminal check preview">
      <h2 className="text-sm font-semibold text-gray-200">Nonterminal checks</h2>
      <p className="text-xs text-gray-400">Running and pending observations first, then stale and unknown. Showing up to 25 identities in this scope.</p>
      {data.active.length === 0 ? <p className="rounded-lg border border-gray-800 p-4 text-sm text-gray-400">No observed nonterminal checks.</p> :
        <div className="overflow-x-auto rounded-lg border border-gray-800">
          <table className="w-full text-left text-sm text-gray-200">
            <thead className="bg-gray-900 text-xs text-gray-400"><tr>{['Check / Repository', 'Provider', 'Observed category', 'Native state', 'Current API category', 'Started', 'Observation received', 'API verification'].map((label) => <th key={label} scope="col" className="px-3 py-3">{label}</th>)}</tr></thead>
            <tbody>{data.active.map((check) => <PreviewRow key={`${check.repository_id}:${check.check_run_id}`} check={check} error={error} verification={verification('preview', {
              repositoryId: check.repository_id, checkRunId: check.check_run_id, name: check.name, lastReceivedAt: check.last_received_at,
              observationId: check.observation_id, observationRevision: check.observation_revision,
            })} />)}</tbody>
          </table>
        </div>}
      {data.running + data.pending + data.stale + data.unknown > data.active.length &&
        <p className="text-xs text-gray-400">Preview truncated. Use the check history filters below to inspect additional identities.</p>}
    </section>
  )
}

function CheckHistory({ checks, verification }: { checks: CheckRunState[]; verification: VerificationControl }) {
  if (checks.length === 0) return (
    <p className="rounded-lg border border-gray-800 p-4 text-sm text-gray-400">No matching check observations. Enable check_run deliveries to start collecting checks.</p>
  )
  return (
    <div className="overflow-x-auto rounded-lg border border-gray-800">
      <table className="w-full text-left text-sm text-gray-200">
        <thead className="bg-gray-900 text-xs text-gray-400">
          <tr>{['Check / Repository', 'Provider', 'Observed state', 'Started', 'Completed', 'Last received', 'API verification'].map((label) => <th key={label} scope="col" className="px-3 py-3">{label}</th>)}</tr>
        </thead>
        <tbody>{checks.map((state) => {
          const { repository, check_run: check } = state.observation.event
          return <CheckRow key={state.first_observation_id} state={state} verification={check.status === 'completed'
            ? <span className="text-xs text-gray-400">Observed completion</span>
            : verification('history', {
              repositoryId: repository.id, checkRunId: check.id, name: check.name, lastReceivedAt: state.last_received_at,
              observationId: state.observation.id, observationRevision: state.observation_revision, appId: check.app?.id, headSha: check.head_sha,
            })} />
        })}</tbody>
      </table>
    </div>
  )
}

function CommitStatusRow({ state }: { state: CommitStatusState }) {
  const { event, last_received_at } = state
  return (
    <tr className="border-t border-gray-800 align-top">
      <td className="px-3 py-3">
        <CheckLink link={safeCheckURL(event.target_url)} name={event.context} />
        <div className="mt-1 text-xs text-gray-500">{event.repository.full_name} · {event.sha.slice(0, 8)}</div>
        {event.description && <div className="mt-1 text-xs text-gray-400">{event.description}</div>}
      </td>
      <td className="px-3 py-3">{event.sender?.login || 'Unknown'}</td>
      <td className="px-3 py-3">{event.state}</td>
      <td className="px-3 py-3 text-xs text-gray-400">{new Date(event.created_at).toLocaleString()}</td>
      <td className="px-3 py-3 text-xs text-gray-400">{new Date(last_received_at).toLocaleString()}</td>
    </tr>
  )
}

function CommitStatusHistory({ statuses }: { statuses: CommitStatusState[] }) {
  if (statuses.length === 0) return (
    <p className="rounded-lg border border-gray-800 p-4 text-sm text-gray-400">No matching commit statuses. Enable status deliveries to start collecting them.</p>
  )
  return (
    <div className="overflow-x-auto rounded-lg border border-gray-800">
      <table className="w-full text-left text-sm text-gray-200">
        <thead className="bg-gray-900 text-xs text-gray-400">
          <tr>{['Context / Repository', 'Sender', 'State', 'Published', 'Last received'].map((label) => <th key={label} scope="col" className="px-3 py-3">{label}</th>)}</tr>
        </thead>
        <tbody>{statuses.map(state => <CommitStatusRow key={state.first_observation_id} state={state} />)}</tbody>
      </table>
    </div>
  )
}

function HistoryPagination({ page, next, onPrevious, onNext }: {
  page: number
  next?: number
  onPrevious: () => void
  onNext: (next: number) => void
}) {
  return (
    <div className="flex items-center justify-end gap-3 text-sm text-gray-400">
      <button type="button" className={buttonClass} disabled={page === 1} onClick={onPrevious}>Previous</button>
      <span>Page {page}</span>
      <button type="button" className={buttonClass} disabled={!next} onClick={() => {
        if (next) onNext(next)
      }}>Next</button>
    </div>
  )
}

type ScopedHistory = { scope: string; cursors: string[]; selectedVerification: string | null }

function emptyHistory(scope: string): ScopedHistory {
  return { scope, cursors: ['0'], selectedVerification: null }
}

// Filter changes and browser restorations discard cursors and detail
// panels from the previous view. Pagination is intentionally transient.
function useScopedHistory(scope: string) {
  const [stored, setStored] = useState(() => emptyHistory(scope))
  const history = stored.scope === scope ? stored : emptyHistory(scope)
  if (stored.scope !== scope) setStored(history)
  const reset = () => setStored(emptyHistory(scope))
  const page = (update: (cursors: string[]) => string[]) => setStored(previous => {
    const current = previous.scope === scope ? previous : emptyHistory(scope)
    return { ...current, cursors: update(current.cursors), selectedVerification: null }
  })
  const toggle = (identity: string) => setStored(previous => {
    const current = previous.scope === scope ? previous : emptyHistory(scope)
    return { ...current, selectedVerification: current.selectedVerification === identity ? null : identity }
  })
  return { ...history, reset, page, toggle }
}

function useAppliedText(applied: string, restoration: number) {
  const [draft, setDraft] = useState({ applied, restoration, value: applied })
  const sameEntry = draft.applied === applied && draft.restoration === restoration
  if (!sameEntry) setDraft({ applied, restoration, value: applied })
  return [sameEntry ? draft.value : applied, (value: string) => setDraft({ applied, restoration, value })] as const
}

type ExternalViewUpdate = (current: ExternalView) => ExternalView
type ChangeExternalView = (update: ExternalViewUpdate) => void

function CheckRuns(props: LiveCheckProps & { projectionRefreshSignal: number; view: CheckRunsView; restoration: number; onViewChange: ChangeExternalView }) {
  const { ready, refreshSignal, connected, view, onViewChange } = props
  const { repositoryId, appId, status, includeNative } = view
  const changeView = (update: (current: CheckRunsView) => CheckRunsView) =>
    onViewChange(current => current.source === 'checks' ? update(current) : current)
  const [statusInput, setStatusInput] = useAppliedText(status, props.restoration)
  const statusTooLong = exceedsCharacterLimit(statusInput, nativeStateCharacterLimit)
  const history = useScopedHistory(JSON.stringify([repositoryId, appId, status, includeNative, props.restoration]))
  const { cursors, selectedVerification } = history
  const beforeId = cursors[cursors.length - 1]
  const key = JSON.stringify([repositoryId, appId, status, beforeId, includeNative])
  const { currentSummary, retrySummary } = useCheckSummary(props, repositoryId, appId, includeNative)
  const projection = useCurrentPRProjection(ready, props.projectionRefreshSignal, connected, repositoryId, appId, includeNative)
  const currentOptions = projection.current?.data.enabled ? projection.current.data : undefined
  const fetchPage = useCallback((signal: AbortSignal) =>
    getCheckRunStates({ repositoryId, appId, status, beforeId, includeNative }, signal),
  [repositoryId, appId, status, beforeId, includeNative])
  const { current, options, optionsUnavailable, retry } = useObservationPage(props, key, fetchPage, 'Could not load check observations.')

  function verificationControl(source: 'preview' | 'history', target: CheckVerificationTarget) {
    const identity = `${source}:${target.repositoryId}:${target.checkRunId}`
    const panelId = `external-verification-${source}-${target.repositoryId}-${target.checkRunId}`
    return <ExternalCheckVerification target={target} expanded={selectedVerification === identity} panelId={panelId}
      onToggle={() => history.toggle(identity)}
      ready={ready} refreshSignal={refreshSignal} connected={connected} />
  }

  return (
    <section className="space-y-4">
      <p className="text-sm text-gray-400">
        Observed GitHub checks from any provider. Recognized native Actions checks are excluded by default on github.com; unclassified checks remain visible. These observations do not contribute to runner metrics.
        Retained status reflects webhook evidence, not a verified live provider state. View an optional API snapshot for an individual nonterminal check; it never changes these observed counts.
      </p>
      <form className="flex flex-wrap items-end gap-3" onSubmit={(e) => {
        e.preventDefault()
        if (statusTooLong) return
        history.reset()
        changeView(current => ({ ...current, status: statusInput.trim() }))
      }}>
        <FilterSelect label="Repository" value={repositoryId} options={combinedCurrentOptions(options.repositories, currentOptions?.repository_options)} onChange={(value) => {
          history.reset()
          changeView(current => ({ ...current, repositoryId: value }))
        }} />
        <FilterSelect label="Provider" value={appId} options={combinedCurrentOptions(options.providers, currentOptions?.providers, true)} onChange={(value) => {
          history.reset()
          changeView(current => ({ ...current, appId: value }))
        }} />
        <label className="flex flex-col gap-1 text-xs text-gray-400">
          Native status
          <input value={statusInput} onChange={(e) => setStatusInput(e.target.value)} aria-invalid={statusTooLong} maxLength={nativeStateCharacterLimit * 2} placeholder="All statuses" className={filterClass} />
        </label>
        <button type="submit" disabled={statusTooLong} className={buttonClass}>Apply status</button>
        {statusTooLong && <p role="alert" className="text-xs text-amber-400">Native status must contain at most {nativeStateCharacterLimit} characters.</p>}
        <label className="flex items-center gap-2 text-sm text-gray-400">
          <input type="checkbox" checked={includeNative} onChange={(e) => {
            history.reset(); changeView(current => ({ ...current, includeNative: e.target.checked }))
          }} /> Include native Actions
        </label>
        <button type="button" className={buttonClass} onClick={() => {
          setStatusInput(''); history.reset(); changeView(() => externalView('checks'))
        }}>Clear filters</button>
      </form>
      <CurrentPROverview projection={projection} source="checks" />
      {currentOptions && <p className="text-xs text-gray-400">Provider choices combine retained evidence and up to 500 current sampled identities; missing choices are not proof of absence.</p>}
      <ReconciledChecks summary={currentSummary} />
      <ObservedCheckOverview summary={currentSummary} retry={retrySummary} />
      <ExternalActivityChart ready={ready} refreshSignal={refreshSignal} connected={connected} repositoryId={repositoryId} appId={appId} includeNative={includeNative} />
      <NonterminalPreview summary={currentSummary} verification={verificationControl} />
      <HistoryWarnings optionsUnavailable={optionsUnavailable} truncated={options.truncated} />
      <HistoryStatus current={current} loading="Loading checks…" retry={retry} />
      {current?.data && <CheckHistory checks={current.data.checks} verification={verificationControl} />}
      <HistoryPagination page={cursors.length} next={current?.data?.next_before_id}
        onPrevious={() => history.page(previous => previous.slice(0, -1))}
        onNext={next => history.page(previous => [...previous, String(next)])} />
    </section>
  )
}

function CommitStatuses(props: LiveCheckProps & { projectionRefreshSignal: number; view: CommitStatusesView; restoration: number; onViewChange: ChangeExternalView }) {
  const { ready, refreshSignal, connected, view, onViewChange } = props
  const { repositoryId, contextName, stateFilter } = view
  const changeView = (update: (current: CommitStatusesView) => CommitStatusesView) =>
    onViewChange(current => current.source === 'statuses' ? update(current) : current)
  const [contextInput, setContextInput] = useAppliedText(contextName, props.restoration)
  const [stateInput, setStateInput] = useAppliedText(stateFilter, props.restoration)
  const contextTooLong = exceedsCharacterLimit(contextInput, contextCharacterLimit)
  const stateTooLong = exceedsCharacterLimit(stateInput, nativeStateCharacterLimit)
  const filtersTooLong = contextTooLong || stateTooLong
  const history = useScopedHistory(JSON.stringify([repositoryId, contextName, stateFilter, props.restoration]))
  const { cursors } = history
  const beforeId = cursors[cursors.length - 1]
  const key = JSON.stringify([repositoryId, contextName, stateFilter, beforeId])
  const fetchPage = useCallback((signal: AbortSignal) =>
    getCommitStatusStates({ repositoryId, context: contextName, state: stateFilter, beforeId }, signal),
  [repositoryId, contextName, stateFilter, beforeId])
  const { current, options, optionsUnavailable, retry } = useObservationPage(props, key, fetchPage, 'Could not load commit statuses.')
  const projection = useCurrentPRProjection(ready, props.projectionRefreshSignal, connected, repositoryId, '0', false)
  const currentOptions = projection.current?.data.enabled ? projection.current.data : undefined

  return (
    <section className="space-y-4">
      <p className="text-sm text-gray-400">
        Retained status history records the latest observed publication per repository, commit and context. The context and sender are not verified provider identities.
      </p>
      <form className="flex flex-wrap items-end gap-3" onSubmit={(e) => {
        e.preventDefault()
        if (filtersTooLong) return
        history.reset(); changeView(current => ({ ...current, contextName: contextInput.trim() ? contextInput : '', stateFilter: stateInput.trim() }))
      }}>
        <FilterSelect label="Repository" value={repositoryId} options={combinedCurrentOptions(options.repositories, currentOptions?.repository_options)} onChange={(value) => {
          history.reset(); changeView(current => ({ ...current, repositoryId: value }))
        }} />
        <label className="flex flex-col gap-1 text-xs text-gray-400">
          Context
          <input value={contextInput} onChange={(e) => setContextInput(e.target.value)} aria-invalid={contextTooLong} maxLength={contextCharacterLimit * 2} placeholder="All contexts (exact match)" className={filterClass} />
        </label>
        <label className="flex flex-col gap-1 text-xs text-gray-400">
          Native state
          <input value={stateInput} onChange={(e) => setStateInput(e.target.value)} aria-invalid={stateTooLong} maxLength={nativeStateCharacterLimit * 2} placeholder="All states" className={filterClass} />
        </label>
        <button type="submit" disabled={filtersTooLong} className={buttonClass}>Apply filters</button>
        {contextTooLong && <p role="alert" className="text-xs text-amber-400">Context must contain at most {contextCharacterLimit} characters.</p>}
        {stateTooLong && <p role="alert" className="text-xs text-amber-400">Native state must contain at most {nativeStateCharacterLimit} characters.</p>}
        <button type="button" className={buttonClass} onClick={() => {
          setContextInput(''); setStateInput(''); history.reset(); changeView(() => externalView('statuses'))
        }}>Clear filters</button>
      </form>
      <CurrentPROverview projection={projection} source="statuses" />
      <CommitStatusOverview ready={ready} refreshSignal={refreshSignal} connected={connected} repositoryId={repositoryId} contextName={contextName} />
      <HistoryWarnings optionsUnavailable={optionsUnavailable} truncated={options.truncated} />
      <HistoryStatus current={current} loading="Loading commit statuses…" retry={retry} />
      {current?.data && <CommitStatusHistory statuses={current.data.statuses} />}
      <HistoryPagination page={cursors.length} next={current?.data?.next_before_id}
        onPrevious={() => history.page(previous => previous.slice(0, -1))}
        onNext={next => history.page(previous => [...previous, String(next)])} />
    </section>
  )
}

type ExternalChecksProps = LiveCheckProps & { statusRefreshSignal?: number; reviewRefreshSignal?: number }

const activitySources: { id: ActivitySource; label: string }[] = [
  { id: 'checks', label: 'Check runs' },
  { id: 'statuses', label: 'Commit statuses' },
  { id: 'reviews', label: 'Review activity' },
]

function ActivityPanel({ view, props, restoration, onViewChange }: { view: ExternalView; props: ExternalChecksProps; restoration: number; onViewChange: ChangeExternalView }) {
  const projectionRefreshSignal = props.refreshSignal + (props.statusRefreshSignal ?? 0)
  switch (view.source) {
    case 'checks': return <CheckRuns {...props} projectionRefreshSignal={projectionRefreshSignal} view={view} restoration={restoration} onViewChange={onViewChange} />
    case 'statuses': return <CommitStatuses {...props} projectionRefreshSignal={projectionRefreshSignal} view={view} restoration={restoration} onViewChange={onViewChange} refreshSignal={props.statusRefreshSignal ?? props.refreshSignal} />
    case 'reviews': return <ReviewActivityPanel {...props} restoration={restoration} refreshSignal={props.reviewRefreshSignal ?? props.refreshSignal} />
    default: return null
  }
}

export function ExternalChecks(props: ExternalChecksProps) {
  const { route, restoration, navigate } = useHashNavigation()
  const view = route.page === 'external-checks' ? route : externalView('checks')
  const source = view.source
  const changeView: ChangeExternalView = update =>
    navigate(current => current.page === 'external-checks' ? update(current) : current)
  return (
    <div className="space-y-4">
      <div role="group" aria-label="Activity source" className="flex flex-wrap gap-2">
        {activitySources.map(({ id, label }) => (
          <button key={id} type="button" aria-pressed={source === id} className={`${buttonClass}${source === id ? ' bg-indigo-500/20' : ''}`} onClick={() => changeView(current => current.source === id ? current : externalView(id))}>{label}</button>
        ))}
      </div>
      <ActivityPanel view={view} props={props} restoration={restoration} onViewChange={changeView} />
    </div>
  )
}
