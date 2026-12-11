import { useEffect, useState } from 'react'
import { getCheckRunOptions, getCheckRunStates } from '../api/client'
import type { CheckRunOption, CheckRunOptions, CheckRunState, CheckRunStatesResponse } from '../api/types'

const emptyOptions: CheckRunOptions = { repositories: [], providers: [], truncated: false }
const filterClass = 'rounded-lg border border-gray-700 bg-gray-800 px-3 py-2 text-sm text-gray-200'
const buttonClass = 'rounded-lg border border-gray-700 px-3 py-2 text-sm text-gray-200 disabled:opacity-40'

function safeCheckURL(value: string): string | undefined {
  try {
    const url = new URL(value)
    if ((url.protocol === 'https:' || url.protocol === 'http:') && !url.username && !url.password) return url.href
  } catch { /* Invalid or relative links are not rendered. */ }
}

function CheckRow({ state }: { state: CheckRunState }) {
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

export function ExternalChecks({ ready, refreshSignal, connected }: {
  ready: boolean
  refreshSignal: number
  connected: boolean
}) {
  const [repositoryId, setRepositoryId] = useState('0')
  const [appId, setAppId] = useState('0')
  const [status, setStatus] = useState('')
  const [includeNative, setIncludeNative] = useState(false)
  const [statusInput, setStatusInput] = useState('')
  const [cursors, setCursors] = useState(['0'])
  const [retry, setRetry] = useState(0)
  const [options, setOptions] = useState(emptyOptions)
  const [result, setResult] = useState<{ key: string; data?: CheckRunStatesResponse; error?: string } | null>(null)
  const beforeId = cursors[cursors.length - 1]
  const key = JSON.stringify([repositoryId, appId, status, beforeId, includeNative])
  const current = result?.key === key ? result : null

  useEffect(() => {
    if (!ready) return
    const controller = new AbortController()
    let busy = false
    async function load() {
      if (busy || controller.signal.aborted) return
      busy = true
      try {
        const [choices, data] = await Promise.all([
          getCheckRunOptions(controller.signal),
          getCheckRunStates({ repositoryId, appId, status, beforeId, includeNative }, controller.signal),
        ])
        if (!controller.signal.aborted) {
          setOptions(choices)
          setResult({ key, data })
        }
      } catch {
        if (!controller.signal.aborted) setResult({ key, error: 'Could not load check observations.' })
      } finally {
        busy = false
      }
    }
    void load()
    // Poll to recover dropped invalidations and retention-driven removals.
    const timer = setInterval(() => { void load() }, 30_000)
    return () => {
      clearInterval(timer)
      controller.abort()
    }
  }, [ready, repositoryId, appId, status, beforeId, includeNative, key, refreshSignal, connected, retry])

  return (
    <section className="space-y-4">
      <p className="text-sm text-gray-400">
        Observed GitHub checks from any provider. Recognized native Actions checks are excluded by default on github.com; unclassified checks remain visible. These observations do not contribute to runner metrics.
        Status reflects webhook evidence, not a verified live provider state.
      </p>
      <form className="flex flex-wrap items-end gap-3" onSubmit={(e) => {
        e.preventDefault()
        setStatus(statusInput.trim())
        setCursors(['0'])
      }}>
        <FilterSelect label="Repository" value={repositoryId} options={options.repositories} onChange={(value) => {
          setRepositoryId(value)
          setCursors(['0'])
        }} />
        <FilterSelect label="Provider" value={appId} options={options.providers} onChange={(value) => {
          setAppId(value)
          setCursors(['0'])
        }} />
        <label className="flex flex-col gap-1 text-xs text-gray-400">
          Native status
          <input value={statusInput} onChange={(e) => setStatusInput(e.target.value)} maxLength={128} placeholder="All statuses" className={filterClass} />
        </label>
        <button type="submit" className={buttonClass}>Apply status</button>
        <label className="flex items-center gap-2 text-sm text-gray-400">
          <input type="checkbox" checked={includeNative} onChange={(e) => {
            setIncludeNative(e.target.checked); setCursors(['0'])
          }} /> Include native Actions
        </label>
        <button type="button" className={buttonClass} onClick={() => {
          setRepositoryId('0'); setAppId('0'); setStatus(''); setStatusInput(''); setIncludeNative(false); setCursors(['0'])
        }}>Clear filters</button>
      </form>
      {options.truncated && <p role="status" className="text-xs text-amber-400">Filter choices are limited to 500 per category.</p>}
      {!current && <p role="status" className="text-sm text-gray-400">Loading checks…</p>}
      {current?.error && (
        <div role="alert" className="text-sm text-gray-300">
          {current.error} <button className={buttonClass} onClick={() => setRetry((value) => value + 1)}>Retry</button>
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
                  <tr>{['Check / Repository', 'Provider', 'Observed state', 'Started', 'Completed', 'Last received'].map((label) => <th key={label} scope="col" className="px-3 py-3">{label}</th>)}</tr>
                </thead>
                <tbody>{current.data.checks.map((state) => <CheckRow key={state.first_observation_id} state={state} />)}</tbody>
              </table>
            </div>
          )}
          <div className="flex items-center justify-end gap-3 text-sm text-gray-400">
            <button type="button" className={buttonClass} disabled={cursors.length === 1} onClick={() => setCursors((previous) => previous.slice(0, -1))}>Previous</button>
            <span>Page {cursors.length}</span>
            <button type="button" className={buttonClass} disabled={!current.data.next_before_id} onClick={() => {
              const next = current.data?.next_before_id
              if (next) setCursors((previous) => [...previous, String(next)])
            }}>Next</button>
          </div>
        </>
      )}
    </section>
  )
}
