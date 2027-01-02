import { useCallback, useState } from 'react'
import { getCommitStatusSummary, getReviewActivitySummary } from '../api/client'
import type { CommitStatusSummary, ReviewActivitySummary } from '../api/types'
import { useQueuedRefresh } from '../hooks/useQueuedRefresh'

interface LiveProps {
  ready: boolean
  refreshSignal: number
  connected: boolean
}

function useEvidence<T>({ ready, refreshSignal, connected }: LiveProps, key: string, fetch: (signal: AbortSignal) => Promise<T>) {
  const [result, setResult] = useState<{ key: string; data?: T; error?: boolean } | null>(null)
  const [retry, setRetry] = useState(0)
  const load = useCallback(async (signal: AbortSignal) => {
    try {
      const data = await fetch(signal)
      if (!signal.aborted) setResult({ key, data })
    } catch {
      if (!signal.aborted) setResult(previous => ({ key, data: previous?.key === key ? previous.data : undefined, error: true }))
    }
  }, [fetch, key])
  useQueuedRefresh(ready, load, refreshSignal, connected, retry)
  return { current: result?.key === key ? result : null, retry: () => setRetry(n => n + 1) }
}

function Counts({ items }: { items: { label: string; value?: number }[] }) {
  return <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 xl:grid-cols-6">
    {items.map(item => <div key={item.label} className="rounded-xl border border-gray-800 bg-gray-900 p-4">
      <div className="text-xs uppercase tracking-wide text-gray-400">{item.label}</div>
      <div className="mt-1 text-2xl font-semibold tabular-nums text-gray-100">{item.value ?? '—'}</div>
    </div>)}
  </div>
}

function RefreshWarning({ hasData, retry }: { hasData: boolean; retry: () => void }) {
  return <p role="status" className="text-xs text-amber-400">Could not refresh overview. {hasData ? 'Showing last successful result.' : 'Counts unavailable.'} <button type="button" className="underline" onClick={retry}>Retry overview</button></p>
}

export function CommitStatusOverview(props: LiveProps & { repositoryId: string; contextName: string }) {
  const { repositoryId, contextName } = props
  const fetch = useCallback((signal: AbortSignal) => getCommitStatusSummary(repositoryId, contextName, signal), [repositoryId, contextName])
  const { current, retry } = useEvidence<CommitStatusSummary>(props, JSON.stringify([repositoryId, contextName]), fetch)
  const data = current?.data
  return <section aria-label="Commit status overview" className="space-y-2">
    <h2 className="text-sm font-semibold text-gray-200">Retained commit status overview</h2>
    <p className="text-xs text-gray-400">Latest retained publication per repository, commit and context. Pending does not distinguish running from queued. Counts are independent of history pagination and native state filter.</p>
    <Counts items={[
      { label: 'Pending', value: data?.pending }, { label: 'Stale pending', value: data?.stale },
      { label: 'Success', value: data?.success }, { label: 'Failure', value: data?.failure },
      { label: 'Error', value: data?.error }, { label: 'Unknown', value: data?.unknown },
    ]} />
    {current?.error && <RefreshWarning hasData={!!data} retry={retry} />}
    {data && Object.values(data).every(n => n === 0) && <p className="text-xs text-gray-400">No retained status evidence in this scope.</p>}
  </section>
}

export function ReviewEvidenceOverview(props: LiveProps) {
  const { current, retry } = useEvidence<ReviewActivitySummary>(props, 'review-evidence', getReviewActivitySummary)
  const data = current?.data
  return <section aria-label="Review evidence overview" className="space-y-3">
    <h2 className="text-sm font-semibold text-gray-200">Review evidence (24h)</h2>
    <p className="text-xs text-gray-400">Observed messages and review submissions, not matched executions. A generic progress message is unclassified unless the provider is identified by supported evidence.</p>
    <Counts items={[
      { label: 'Requests', value: data?.requested }, { label: 'Progress signals', value: data?.progress_observed },
      { label: 'Review publication signals', value: data?.review_published }, { label: 'Rate limits', value: data?.rate_limit_observed },
      { label: 'Failure reports', value: data?.failure_reported }, { label: 'Other signals', value: data?.other },
    ]} />
    {current?.error && <RefreshWarning hasData={!!data} retry={retry} />}
    {data && <>
      <p className="text-xs text-gray-400">Window: {new Date(data.from).toLocaleString()} – {new Date(data.until).toLocaleString()} (end exclusive). Delivery gaps and retention may limit coverage.</p>
      <h3 className="text-sm font-semibold text-gray-200">Latest observed signals</h3>
      <p className="text-xs text-gray-400">Up to 25 repository / PR / provider / actor groups. Not live status. Requests and bot responses remain separate.</p>
      {data.latest.length === 0 ? <p className="text-xs text-gray-400">No review evidence in this window.</p> :
        <div className="overflow-x-auto rounded-lg border border-gray-800">
          <table className="w-full text-left text-sm text-gray-200">
            <thead className="bg-gray-900 text-xs text-gray-400"><tr>{['Repository / PR', 'Provider / Actor', 'Latest evidence', 'Mode', 'Occurred'].map(label => <th key={label} scope="col" className="px-3 py-3">{label}</th>)}</tr></thead>
            <tbody>{data.latest.map(a => <tr key={a.id} className="border-t border-gray-800">
              <td className="px-3 py-3">{a.repository.full_name} #{a.pr}</td>
              <td className="px-3 py-3">{a.provider}<div className="text-xs text-gray-400">{a.actor}</div></td>
              <td className="px-3 py-3">{a.kind.replace(/_/g, ' ')}</td>
              <td className="px-3 py-3">{a.mode || 'Unknown'}</td>
              <td className="px-3 py-3">{new Date(a.occurred_at).toLocaleString()}</td>
            </tr>)}</tbody>
          </table>
        </div>}
    </>}
  </section>
}
