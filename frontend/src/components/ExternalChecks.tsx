import { useCallback, useState } from 'react'
import type { ReactNode } from 'react'
import { ExternalCheckVerification } from './ExternalCheckVerification'
import type { CheckVerificationTarget } from './ExternalCheckVerification'
import { CommitStatusOverview } from './ExternalEvidenceOverview'
import { ExternalActivityChart } from './ExternalActivityChart'
import { ReviewActivityPanel } from './ReviewActivityPanel'
import { useQueuedRefresh } from '../hooks/useQueuedRefresh'
import { getCheckRunOptions, getCheckRunStates, getCommitStatusStates, getExternalCheckSummary } from '../api/client'
import type { CheckRunOption, CheckRunOptions, CheckRunState, CheckRunStatesResponse, CommitStatusStatesResponse, ExternalCheckSummary } from '../api/types'

// Match the API's Unicode code-point limit (HTML maxLength counts UTF-16).
const contextCharacterLimit = 512
const nativeStateCharacterLimit = 128

function exceedsCharacterLimit(value: string, limit: number): boolean {
  return Array.from(value).length > limit
}

const emptyOptions: CheckRunOptions = { repositories: [], providers: [], truncated: false }
const filterClass = 'rounded-lg border border-gray-700 bg-gray-800 px-3 py-2 text-sm text-gray-200'
const buttonClass = 'rounded-lg border border-gray-700 px-3 py-2 text-sm text-gray-200 disabled:opacity-40'

function safeCheckURL(value: string | null): string | undefined {
  if (!value) return undefined
  try {
    const url = new URL(value)
    if ((url.protocol === 'https:' || url.protocol === 'http:') && !url.username && !url.password) return url.href
  } catch { /* Invalid or relative links are not rendered. */ }
}

function CheckRow({ state, verification }: { state: CheckRunState; verification: ReactNode }) {
  const { repository, check_run: run } = state.observation.event
  const link = safeCheckURL(run.details_url) ?? safeCheckURL(run.html_url)
  const provider = run.app?.name || run.app?.slug || (run.app?.id ? 'App #' + run.app.id : 'Unidentified provider')
  const nativeStatus = run.status.replace(/_/g, ' ')
  const nativeConclusion = run.conclusion.replace(/_/g, ' ')
  return (
    <tr className="border-t border-gray-800 align-top">
      <td className="px-3 py-3">
        {link ? <a href={link} target="_blank" rel="noopener noreferrer" className="text-indigo-400 hover:underline">{run.name}</a> : <span>{run.name}</span>}
        <div className="mt-1 text-xs text-gray-500">{repository.full_name} · {run.head_sha.slice(0, 8)}</div>
        {run.pull_requests?.map((pr) => (
          <span key={pr.base.repo.id + ':' + pr.number} className="mr-2 text-xs text-gray-400">{pr.base.repo.full_name} #{pr.number}</span>
        ))}
      </td>
      <td className="px-3 py-3">{provider}</td>
      <td className="px-3 py-3">
        <div>{nativeStatus}</div>
        {nativeConclusion && <div className="text-xs text-gray-400">{nativeConclusion}</div>}
        {state.ordering_uncertain && <div className="text-xs text-amber-400">Ordering uncertain</div>}
      </td>
      <td className="px-3 py-3 text-xs text-gray-400">
        {run.started_at ? new Date(run.started_at).toLocaleString() : 'Unknown'}
      </td>
      <td className="px-3 py-3 text-xs text-gray-400">
        {run.completed_at ? new Date(run.completed_at).toLocaleString() : '—'}
      </td>
      <td className="px-3 py-3 text-xs text-gray-400">{new Date(state.last_received_at).toLocaleString()}</td>
      <td className="px-3 py-3">{verification}</td>
    </tr>
  )
}

function FilterSelect({ label, value, options, onChange }: {
  label: string
  value: string
  options: CheckRunOption[]
  onChange: (value: string) => void
}) {
  return (
    <label className="flex flex-col gap-1 text-xs text-gray-400">
      {label}
      <select value={value} onChange={(e) => onChange(e.target.value)} className={filterClass}>
        <option value="0">All</option>
        {value !== '0' && !options.some((option) => String(option.id) === value) && <option value={value}>ID {value}</option>}
        {options.map((option) => <option key={option.id} value={String(option.id)}>{option.label} ({option.id})</option>)}
      </select>
    </label>
  )
}

interface LiveCheckProps {
  ready: boolean
  refreshSignal: number
  connected: boolean
}

function CheckRuns({ ready, refreshSignal, connected }: LiveCheckProps) {
  const [repositoryId, setRepositoryId] = useState('0')
  const [appId, setAppId] = useState('0')
  const [status, setStatus] = useState('')
  const [includeNative, setIncludeNative] = useState(false)
  const [selectedVerification, setSelectedVerification] = useState<string | null>(null)
  const [statusInput, setStatusInput] = useState('')
  const statusTooLong = exceedsCharacterLimit(statusInput, nativeStateCharacterLimit)
  const [cursors, setCursors] = useState(['0'])
  const [retry, setRetry] = useState(0)
  const [options, setOptions] = useState(emptyOptions)
  const [optionsUnavailable, setOptionsUnavailable] = useState(false)
  const [result, setResult] = useState<{ key: string; data?: CheckRunStatesResponse; error?: string } | null>(null)
  const [summary, setSummary] = useState<{ key: string; data?: ExternalCheckSummary; error?: boolean } | null>(null)
  const [summaryRetry, setSummaryRetry] = useState(0)
  const summaryKey = JSON.stringify([repositoryId, appId, includeNative])
  const currentSummary = summary?.key === summaryKey ? summary : null
  const beforeId = cursors[cursors.length - 1]
  const key = JSON.stringify([repositoryId, appId, status, beforeId, includeNative])
  const current = result?.key === key ? result : null

  function verificationControl(source: 'preview' | 'history', target: CheckVerificationTarget) {
    const identity = `${source}:${target.repositoryId}:${target.checkRunId}`
    const panelId = `external-verification-${source}-${target.repositoryId}-${target.checkRunId}`
    return <ExternalCheckVerification target={target} expanded={selectedVerification === identity} panelId={panelId}
      onToggle={() => setSelectedVerification((previous) => previous === identity ? null : identity)}
      ready={ready} refreshSignal={refreshSignal} connected={connected} />
  }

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
      getCheckRunStates({ repositoryId, appId, status, beforeId, includeNative }, signal).then(
        (data) => {
          if (!signal.aborted) setResult({ key, data })
        },
        () => {
          if (!signal.aborted) setResult(previous => ({ key, data: previous?.key === key ? previous.data : undefined, error: 'Could not load check observations.' }))
        },
      ),
    ])
  }, [repositoryId, appId, status, beforeId, includeNative, key])

  useQueuedRefresh(ready, load, refreshSignal, connected, retry)

  return (
    <section className="space-y-4">
      <p className="text-sm text-gray-400">
        Observed GitHub checks from any provider. Recognized native Actions checks are excluded by default on github.com; unclassified checks remain visible. These observations do not contribute to runner metrics.
        Status reflects webhook evidence, not a verified live provider state. View an optional API snapshot for an individual nonterminal check; it never changes these observed counts.
      </p>
      <form className="flex flex-wrap items-end gap-3" onSubmit={(e) => {
        e.preventDefault()
        if (statusTooLong) return
        setStatus(statusInput.trim())
        setSelectedVerification(null)
        setCursors(['0'])
      }}>
        <FilterSelect label="Repository" value={repositoryId} options={options.repositories} onChange={(value) => {
          setRepositoryId(value)
          setSelectedVerification(null)
          setCursors(['0'])
        }} />
        <FilterSelect label="Provider" value={appId} options={options.providers} onChange={(value) => {
          setAppId(value)
          setSelectedVerification(null)
          setCursors(['0'])
        }} />
        <label className="flex flex-col gap-1 text-xs text-gray-400">
          Native status
          <input value={statusInput} onChange={(e) => setStatusInput(e.target.value)} aria-invalid={statusTooLong} maxLength={nativeStateCharacterLimit * 2} placeholder="All statuses" className={filterClass} />
        </label>
        <button type="submit" disabled={statusTooLong} className={buttonClass}>Apply status</button>
        {statusTooLong && <p role="alert" className="text-xs text-amber-400">Native status must contain at most {nativeStateCharacterLimit} characters.</p>}
        <label className="flex items-center gap-2 text-sm text-gray-400">
          <input type="checkbox" checked={includeNative} onChange={(e) => {
            setIncludeNative(e.target.checked); setSelectedVerification(null); setCursors(['0'])
          }} /> Include native Actions
        </label>
        <button type="button" className={buttonClass} onClick={() => {
          setRepositoryId('0'); setAppId('0'); setStatus(''); setStatusInput(''); setIncludeNative(false); setSelectedVerification(null); setCursors(['0'])
        }}>Clear filters</button>
      </form>
      <section aria-label="Verified GitHub API checks" className="space-y-2">
        <h2 className="text-sm font-semibold text-gray-200">Reconciled checks (GitHub API)</h2>
        <p className="text-xs text-gray-400">Reconciles retained nonterminal check identities with fresh GitHub API snapshots. Open-PR running and pending require verified current-head membership; separate scope-unproven counts confirm API status only. Pending is not running. Coverage is partial: a bounded quota-aware sweep uses up to 40 sequential HTTP dispatches, or up to ten when rate-limit evidence is unavailable; a shared quota reserve can reduce this further. API state is not a review provider heartbeat, and checks never observed locally are outside this count.</p>
        {currentSummary?.data?.current && !currentSummary.error ? <>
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
                <p className={`mt-1 text-2xl font-semibold tabular-nums ${color}`}>{currentSummary.data?.current?.[field] ?? "—"}</p>
              </div>
            ))}
          </div>
          <p className="text-xs text-gray-400">As of {new Date(currentSummary.data.current.as_of).toLocaleString()}; evidence expires after {Math.round(currentSummary.data.current.freshness_seconds / 60)} minutes. Unverified means missing or invalid exact-revision evidence, including legacy obsolete records without proven merge state. Scope unproven confirms status only, not open-PR membership. Expired evidence reports only the last confirmation, not current presence or absence of activity. A zero running count means none verified, not that no reviews are running. API completed repairs the current view only, not webhook history.</p>
        </> : <p className="text-xs text-amber-400">{currentSummary?.error ? 'Could not refresh the API-reconciled counts. Current status is unknown.' : currentSummary?.data ? 'API reconciliation is disabled or unavailable. Verified running and pending counts are unknown.' : 'Verified current counts unavailable.'}</p>}
      </section>
      <section aria-label="Check overview" className="space-y-2">
        <h2 className="text-sm font-semibold text-gray-200">Observed webhook history</h2>
        <p className="text-xs text-gray-400">Observed check identities across the selected repository and provider, independent of table status and pagination. Not a verified live execution count.</p>
        <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 xl:grid-cols-5">
          {([
            ['Observed running', 'running', 'text-emerald-400'],
            ['Observed pending', 'pending', 'text-amber-400'],
            ['Stale', 'stale', 'text-orange-400'],
            ['Unknown', 'unknown', 'text-gray-300'],
            ['Completed (retained)', 'completed', 'text-gray-100'],
          ] as const).map(([label, field, color]) => (
            <div key={field} className="rounded-xl border border-gray-800 bg-gray-900 p-4">
              <p className="text-xs uppercase tracking-wide text-gray-400">{label}</p>
              <p className={`mt-1 text-2xl font-semibold tabular-nums ${color}`}>{currentSummary?.data?.[field] ?? '—'}</p>
            </div>
          ))}
        </div>
        {currentSummary?.error && <p className="text-xs text-amber-400">Could not refresh check overview. {currentSummary.data ? 'Showing the last successful result.' : 'Counts unavailable.'} <button type="button" className={buttonClass} onClick={() => setSummaryRetry((value) => value + 1)}>Retry overview</button></p>}
        {currentSummary?.data && [currentSummary.data.running, currentSummary.data.pending, currentSummary.data.stale, currentSummary.data.unknown, currentSummary.data.completed].every((count) => count === 0) && <p className="text-xs text-gray-400">No retained check evidence in this scope.</p>}
      </section>
      <ExternalActivityChart ready={ready} refreshSignal={refreshSignal} connected={connected} repositoryId={repositoryId} appId={appId} includeNative={includeNative} />
      {currentSummary?.data && <section className="space-y-2" aria-label="Nonterminal check preview">
        <h2 className="text-sm font-semibold text-gray-200">Nonterminal checks</h2>
        <p className="text-xs text-gray-400">Running and pending observations first, then stale and unknown. Showing up to 25 identities in this scope.</p>
        {currentSummary.data.active.length === 0 ? <p className="rounded-lg border border-gray-800 p-4 text-sm text-gray-400">No observed nonterminal checks.</p> :
          <div className="overflow-x-auto rounded-lg border border-gray-800">
            <table className="w-full text-left text-sm text-gray-200">
              <thead className="bg-gray-900 text-xs text-gray-400"><tr>{['Check / Repository', 'Provider', 'Observed category', 'Native state', 'Current API category', 'Started', 'Observation received', 'API verification'].map((label) => <th key={label} scope="col" className="px-3 py-3">{label}</th>)}</tr></thead>
              <tbody>{currentSummary.data.active.map((check) => <tr key={check.repository_id + ':' + check.check_run_id} className="border-t border-gray-800">
                <td className="px-3 py-3">{check.name}<div className="text-xs text-gray-500">{check.repository}</div></td>
                <td className="px-3 py-3">{check.provider}</td>
                <td className="px-3 py-3">{check.category}</td>
                <td className="px-3 py-3">{check.native_status.replace(/_/g, ' ')}</td>
                <td className="px-3 py-3">{!currentSummary.error && check.current_category ? check.current_category.replace(/_/g, ' ') : '—'}{!currentSummary.error && check.current_verified_at && <div className="text-xs text-gray-500">{new Date(check.current_verified_at).toLocaleString()}</div>}</td>
                <td className="px-3 py-3 text-xs text-gray-400">{check.started_at ? new Date(check.started_at).toLocaleString() : 'Unknown'}</td>
                <td className="px-3 py-3 text-xs text-gray-400">{new Date(check.observed_at).toLocaleString()}</td>
                <td className="px-3 py-3">{verificationControl('preview', {
                  repositoryId: check.repository_id, checkRunId: check.check_run_id, name: check.name, lastReceivedAt: check.last_received_at,
                  observationId: check.observation_id, observationRevision: check.observation_revision,
                })}</td>
              </tr>)}</tbody>
            </table>
          </div>}
        {currentSummary.data.running + currentSummary.data.pending + currentSummary.data.stale + currentSummary.data.unknown > currentSummary.data.active.length &&
          <p className="text-xs text-gray-400">Preview truncated. Use the check history filters below to inspect additional identities.</p>}
      </section>}
      {optionsUnavailable && <p role="status" className="text-xs text-amber-400">Filter choices could not be refreshed. Previously loaded choices remain available.</p>}
      {options.truncated && <p role="status" className="text-xs text-amber-400">Filter choices are limited to 500 per category.</p>}
      {!current && <p role="status" className="text-sm text-gray-400">Loading checks…</p>}
      {current?.error && (
        <div role="alert" className="text-sm text-gray-300">
          {current.error} {current.data && 'Showing last successful result.'} <button className={buttonClass} onClick={() => setRetry((value) => value + 1)}>Retry</button>
        </div>
      )}
      {current?.data && (
        <>
          {current.data.checks.length === 0 ? (
            <p className="rounded-lg border border-gray-800 p-4 text-sm text-gray-400">No matching check observations. Enable check_run deliveries to start collecting checks.</p>
          ) : (
            <div className="overflow-x-auto rounded-lg border border-gray-800">
              <table className="w-full text-left text-sm text-gray-200">
                <thead className="bg-gray-900 text-xs text-gray-400">
                  <tr>{['Check / Repository', 'Provider', 'Observed state', 'Started', 'Completed', 'Last received', 'API verification'].map((label) => <th key={label} scope="col" className="px-3 py-3">{label}</th>)}</tr>
                </thead>
                <tbody>{current.data.checks.map((state) => {
                  const { repository, check_run: check } = state.observation.event
                  return <CheckRow key={state.first_observation_id} state={state} verification={check.status === 'completed'
                    ? <span className="text-xs text-gray-400">Observed completion</span>
                    : verificationControl('history', {
                      repositoryId: repository.id, checkRunId: check.id, name: check.name, lastReceivedAt: state.last_received_at,
                      observationId: state.observation.id, observationRevision: state.observation_revision, appId: check.app?.id, headSha: check.head_sha,
                    })} />
                })}</tbody>
              </table>
            </div>
          )}
        </>
      )}
      <div className="flex items-center justify-end gap-3 text-sm text-gray-400">
        <button type="button" className={buttonClass} disabled={cursors.length === 1} onClick={() => { setSelectedVerification(null); setCursors((previous) => previous.slice(0, -1)) }}>Previous</button>
        <span>Page {cursors.length}</span>
        <button type="button" className={buttonClass} disabled={!current?.data?.next_before_id} onClick={() => {
          const next = current?.data?.next_before_id
          if (next) { setSelectedVerification(null); setCursors((previous) => [...previous, String(next)]) }
        }}>Next</button>
      </div>
    </section>
  )
}

function CommitStatuses({ ready, refreshSignal, connected }: LiveCheckProps) {
  const [repositoryId, setRepositoryId] = useState('0')
  const [contextInput, setContextInput] = useState('')
  const [contextName, setContextName] = useState('')
  const [stateInput, setStateInput] = useState('')
  const contextTooLong = exceedsCharacterLimit(contextInput, contextCharacterLimit)
  const stateTooLong = exceedsCharacterLimit(stateInput, nativeStateCharacterLimit)
  const [stateFilter, setStateFilter] = useState('')
  const [cursors, setCursors] = useState(['0'])
  const [retry, setRetry] = useState(0)
  const [options, setOptions] = useState(emptyOptions)
  const [optionsUnavailable, setOptionsUnavailable] = useState(false)
  const [result, setResult] = useState<{ key: string; data?: CommitStatusStatesResponse; error?: string } | null>(null)
  const beforeId = cursors[cursors.length - 1]
  const key = JSON.stringify([repositoryId, contextName, stateFilter, beforeId])
  const current = result?.key === key ? result : null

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
      getCommitStatusStates({ repositoryId, context: contextName, state: stateFilter, beforeId }, signal).then(
        (data) => {
          if (!signal.aborted) setResult({ key, data })
        },
        () => {
          if (!signal.aborted) setResult(previous => ({ key, data: previous?.key === key ? previous.data : undefined, error: 'Could not load commit statuses.' }))
        },
      ),
    ])
  }, [repositoryId, contextName, stateFilter, beforeId, key])

  useQueuedRefresh(ready, load, refreshSignal, connected, retry)

  return (
    <section className="space-y-4">
      <p className="text-sm text-gray-400">
        Latest observed publication per repository, commit and context. The context and sender are not verified provider identities.
      </p>
      <form className="flex flex-wrap items-end gap-3" onSubmit={(e) => {
        e.preventDefault()
        if (contextTooLong || stateTooLong) return
        setContextName(contextInput.trim() ? contextInput : ''); setStateFilter(stateInput.trim()); setCursors(['0'])
      }}>
        <FilterSelect label="Repository" value={repositoryId} options={options.repositories} onChange={(value) => {
          setRepositoryId(value); setCursors(['0'])
        }} />
        <label className="flex flex-col gap-1 text-xs text-gray-400">
          Context
          <input value={contextInput} onChange={(e) => setContextInput(e.target.value)} aria-invalid={contextTooLong} maxLength={contextCharacterLimit * 2} placeholder="All contexts (exact match)" className={filterClass} />
        </label>
        <label className="flex flex-col gap-1 text-xs text-gray-400">
          Native state
          <input value={stateInput} onChange={(e) => setStateInput(e.target.value)} aria-invalid={stateTooLong} maxLength={nativeStateCharacterLimit * 2} placeholder="All states" className={filterClass} />
        </label>
        <button type="submit" disabled={contextTooLong || stateTooLong} className={buttonClass}>Apply filters</button>
        {contextTooLong && <p role="alert" className="text-xs text-amber-400">Context must contain at most {contextCharacterLimit} characters.</p>}
        {stateTooLong && <p role="alert" className="text-xs text-amber-400">Native state must contain at most {nativeStateCharacterLimit} characters.</p>}
        <button type="button" className={buttonClass} onClick={() => {
          setRepositoryId('0'); setContextInput(''); setContextName(''); setStateInput(''); setStateFilter(''); setCursors(['0'])
        }}>Clear filters</button>
      </form>
      <CommitStatusOverview ready={ready} refreshSignal={refreshSignal} connected={connected} repositoryId={repositoryId} contextName={contextName} />
      {optionsUnavailable && <p role="status" className="text-xs text-amber-400">Filter choices could not be refreshed. Previously loaded choices remain available.</p>}
      {options.truncated && <p role="status" className="text-xs text-amber-400">Filter choices are limited to 500 per category.</p>}
      {!current && <p role="status" className="text-sm text-gray-400">Loading commit statuses…</p>}
      {current?.error && <div role="alert" className="text-sm text-gray-300">
        {current.error} {current.data && 'Showing last successful result.'} <button type="button" className={buttonClass} onClick={() => setRetry((value) => value + 1)}>Retry</button>
      </div>}
      {current?.data && (
        <>
          {current.data.statuses.length === 0 ? (
            <p className="rounded-lg border border-gray-800 p-4 text-sm text-gray-400">No matching commit statuses. Enable status deliveries to start collecting them.</p>
          ) : (
            <div className="overflow-x-auto rounded-lg border border-gray-800">
              <table className="w-full text-left text-sm text-gray-200">
                <thead className="bg-gray-900 text-xs text-gray-400">
                  <tr>{['Context / Repository', 'Sender', 'State', 'Published', 'Last received'].map((label) => <th key={label} scope="col" className="px-3 py-3">{label}</th>)}</tr>
                </thead>
                <tbody>{current.data.statuses.map(({ first_observation_id, last_received_at, event }) => {
                  const link = safeCheckURL(event.target_url)
                  return (
                    <tr key={first_observation_id} className="border-t border-gray-800 align-top">
                      <td className="px-3 py-3">
                        {link ? <a href={link} target="_blank" rel="noopener noreferrer" className="text-indigo-400 hover:underline">{event.context}</a> : <span>{event.context}</span>}
                        <div className="mt-1 text-xs text-gray-500">{event.repository.full_name} · {event.sha.slice(0, 8)}</div>
                        {event.description && <div className="mt-1 text-xs text-gray-400">{event.description}</div>}
                      </td>
                      <td className="px-3 py-3">{event.sender?.login || 'Unknown'}</td>
                      <td className="px-3 py-3">{event.state}</td>
                      <td className="px-3 py-3 text-xs text-gray-400">{new Date(event.created_at).toLocaleString()}</td>
                      <td className="px-3 py-3 text-xs text-gray-400">{new Date(last_received_at).toLocaleString()}</td>
                    </tr>
                  )
                })}</tbody>
              </table>
            </div>
          )}
        </>
      )}
      <div className="flex items-center justify-end gap-3 text-sm text-gray-400">
        <button type="button" className={buttonClass} disabled={cursors.length === 1} onClick={() => setCursors((previous) => previous.slice(0, -1))}>Previous</button>
        <span>Page {cursors.length}</span>
        <button type="button" className={buttonClass} disabled={!current?.data?.next_before_id} onClick={() => {
          const next = current?.data?.next_before_id
          if (next) setCursors((previous) => [...previous, String(next)])
        }}>Next</button>
      </div>
    </section>
  )
}

export function ExternalChecks(props: LiveCheckProps & { statusRefreshSignal?: number; reviewRefreshSignal?: number }) {
  const [source, setSource] = useState<'checks' | 'statuses' | 'reviews'>('checks')
  return (
    <div className="space-y-4">
      <div role="group" aria-label="Activity source" className="flex flex-wrap gap-2">
        <button type="button" aria-pressed={source === 'checks'} className={buttonClass + (source === 'checks' ? ' bg-indigo-500/20' : '')} onClick={() => setSource('checks')}>Check runs</button>
        <button type="button" aria-pressed={source === 'statuses'} className={buttonClass + (source === 'statuses' ? ' bg-indigo-500/20' : '')} onClick={() => setSource('statuses')}>Commit statuses</button>
        <button type="button" aria-pressed={source === 'reviews'} className={buttonClass + (source === 'reviews' ? ' bg-indigo-500/20' : '')} onClick={() => setSource('reviews')}>Review activity</button>
      </div>
      {source === 'checks' ? <CheckRuns {...props} /> : source === 'statuses' ? <CommitStatuses {...props} refreshSignal={props.statusRefreshSignal ?? props.refreshSignal} /> : <ReviewActivityPanel {...props} refreshSignal={props.reviewRefreshSignal ?? props.refreshSignal} />}
    </div>
  )
}
