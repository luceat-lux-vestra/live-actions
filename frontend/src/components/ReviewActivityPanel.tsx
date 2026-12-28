import { useCallback, useState } from 'react'
import { ReviewEvidenceOverview } from './ExternalEvidenceOverview'
import { getReviewActivity } from '../api/client'
import type { ReviewActivityResponse } from '../api/types'
import { useQueuedRefresh } from '../hooks/useQueuedRefresh'

const buttonClass = 'rounded-lg border border-gray-700 px-3 py-2 text-sm text-gray-200 disabled:opacity-40'

const useRestoredReviewCursors = (restoration: number) => {
  // Reset only transient pagination before deriving the request cursor.
  // The independent overview stays mounted and its query is unchanged.
  const [history, setHistory] = useState({ restoration, cursors: ['0'] })
  const sameEntry = history.restoration === restoration
  const cursors = sameEntry ? history.cursors : ['0']
  if (!sameEntry) setHistory({ restoration, cursors })
  const updateCursors = (update: (previous: string[]) => string[]) =>
    setHistory(previous => previous.restoration === restoration
      ? { ...previous, cursors: update(previous.cursors) }
      : previous)
  return { cursors, updateCursors }
}

export function ReviewActivityPanel({ ready, refreshSignal, connected, restoration }: {
  ready: boolean; refreshSignal: number; connected: boolean; restoration: number
}) {
  const { cursors, updateCursors } = useRestoredReviewCursors(restoration)
  const [retry, setRetry] = useState(0)
  const [result, setResult] = useState<{ cursor: string; data?: ReviewActivityResponse; error?: boolean } | null>(null)
  const cursor = cursors[cursors.length - 1]
  const current = result?.cursor === cursor ? result : null
  const load = useCallback(async (signal: AbortSignal) => {
    try {
      const data = await getReviewActivity(cursor, signal)
      if (!signal.aborted) setResult({ cursor, data })
    } catch {
      if (!signal.aborted) setResult(previous => ({ cursor, data: previous?.cursor === cursor ? previous.data : undefined, error: true }))
    }
  }, [cursor])
  useQueuedRefresh(ready, load, refreshSignal, connected, retry)
  return (
    <section className="space-y-4">
      <p className="text-sm text-gray-400">Observed review requests and bot responses, most recently stored first. A response is not matched to an individual request; publication does not imply code approval or a distinct review execution. Native submitted-review events can include bot replies. Missing events remain unknown.</p>
      <ReviewEvidenceOverview ready={ready} refreshSignal={refreshSignal} connected={connected} />
      {!current && <p role="status">Loading review activity…</p>}
      {current?.error && <p role="alert">{current.data ? 'Could not refresh review activity. Showing previously loaded data.' : 'Could not load review activity.'} <button type="button" className={buttonClass} onClick={() => setRetry(n => n + 1)}>Retry</button></p>}
      {current?.data && <>
        {current.data.activity.length === 0 ? <p className="text-sm text-gray-400">No review activity observed. Enable issue_comment and pull_request_review deliveries.</p> :
          <div className="overflow-x-auto rounded-lg border border-gray-800">
            <table className="w-full text-left text-sm text-gray-200">
              <thead className="bg-gray-900 text-xs text-gray-400"><tr>{['Repository / PR', 'Provider / Actor', 'Evidence', 'Mode', 'Occurred', 'Received'].map(label => <th key={label} scope="col" className="px-3 py-3">{label}</th>)}</tr></thead>
              <tbody>{current.data.activity.map(a => <tr key={a.id} className="border-t border-gray-800">
                <td className="px-3 py-3">{a.repository.full_name} #{a.pr}</td>
                <td className="px-3 py-3">{a.provider}<div className="text-xs text-gray-400">{a.actor}</div></td>
                <td className="px-3 py-3">{a.kind.replace(/_/g, ' ')}</td>
                <td className="px-3 py-3">{a.mode || 'Unknown'}</td>
                <td className="px-3 py-3">{new Date(a.occurred_at).toLocaleString()}</td>
                <td className="px-3 py-3">{new Date(a.received_at).toLocaleString()}</td>
              </tr>)}</tbody>
            </table>
          </div>}
      </>}
      <div className="flex items-center justify-end gap-3">
          <button type="button" className={buttonClass} disabled={cursors.length === 1} onClick={() => updateCursors(p => p.slice(0, -1))}>Previous</button>
          <span>Page {cursors.length}</span>
          <button type="button" className={buttonClass} disabled={!current?.data?.next_before_id} onClick={() => {
            const next = current?.data?.next_before_id
            if (next) updateCursors(p => [...p, String(next)])
          }}>Next</button>
      </div>
    </section>
  )
}
