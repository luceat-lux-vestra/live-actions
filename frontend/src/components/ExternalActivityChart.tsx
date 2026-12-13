import { useCallback, useState } from 'react'
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { getExternalCheckHistory } from '../api/client'
import type { ExternalCheckHistory, Period } from '../api/types'
import { useQueuedRefresh } from '../hooks/useQueuedRefresh'
import { formatSeconds, formatTime, PERIODS } from '../utils/format'

interface Props {
  ready: boolean
  refreshSignal: number
  connected: boolean
  repositoryId: string
  appId: string
  includeNative: boolean
}

export function ExternalActivityChart({ ready, refreshSignal, connected, repositoryId, appId, includeNative }: Props) {
  const [period, setPeriod] = useState<Period>('day')
  const [retry, setRetry] = useState(0)
  const [result, setResult] = useState<{ key: string; data?: ExternalCheckHistory; error?: boolean } | null>(null)
  const key = JSON.stringify([repositoryId, appId, includeNative, period])
  const current = result?.key === key ? result : null
  const data = current?.data
  const load = useCallback(async (signal: AbortSignal) => {
    try {
      const response = await getExternalCheckHistory(repositoryId, appId, includeNative, period, signal)
      if (!signal.aborted) setResult({ key, data: response })
    } catch {
      if (!signal.aborted) setResult(previous => ({ key, data: previous?.key === key ? previous.data : undefined, error: true }))
    }
  }, [repositoryId, appId, includeNative, period, key])
  useQueuedRefresh(ready, load, refreshSignal, connected, retry)

  return (
    <section aria-label="External activity" className="space-y-3 rounded-xl border border-gray-800 bg-gray-900 p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="text-sm font-semibold text-gray-200">External Activity</h2>
        <div role="group" aria-label="Activity period" className="flex rounded-lg border border-gray-700 bg-gray-800 p-0.5">
          {PERIODS.map(p => (
            <button key={p.value} type="button" aria-pressed={p.value === period}
              className={'rounded-md px-3 py-1.5 text-xs ' + (p.value === period ? 'bg-gray-700 text-white' : 'text-gray-400')}
              onClick={() => setPeriod(p.value)}>{p.value === 'month' ? '30d' : p.label}</button>
          ))}
        </div>
      </div>
      <p className="text-xs text-gray-400">Retained check identities by native completion time. Failure is a subset of completed. This is observed history, not concurrent executions.</p>
      <div className="grid grid-cols-3 gap-3 text-sm text-gray-400">
        <div>Completed <div className="text-lg font-semibold text-gray-100">{data?.completed ?? '—'}</div></div>
        <div>Failed <div className="text-lg font-semibold text-red-400">{data?.failed ?? '—'}</div></div>
        <div>Avg timestamp duration <div className="text-lg font-semibold text-gray-100">{data?.avg_duration_seconds != null ? formatSeconds(data.avg_duration_seconds) : '—'}</div>
          <div className="text-xs">{data ? data.duration_samples + ' valid samples' : 'Samples unavailable'}</div></div>
      </div>
      {current?.error && <p role="status" className="text-xs text-amber-400">Could not refresh activity. {data ? 'Showing last successful result.' : 'History unavailable.'} <button type="button" className="underline" onClick={() => setRetry(v => v + 1)}>Retry activity</button></p>}
      {!current && <p className="text-sm text-gray-400">Loading activity…</p>}
      {data && data.completed === 0 && <p className="text-sm text-gray-400">No dated completion evidence for this period.</p>}
      {data && data.completed > 0 && (
        <div className="h-[240px] sm:h-[300px]">
          <ResponsiveContainer width="100%" height="100%">
            <BarChart data={data.points.map(p => ({ ...p, other: p.completed - p.failed }))}>
              <CartesianGrid strokeDasharray="3 3" stroke="#374151" />
              <XAxis dataKey="timestamp" tickFormatter={v => formatTime(v, period)} fontSize={11} tick={{ fill: '#9ca3af' }} minTickGap={32} />
              <YAxis allowDecimals={false} fontSize={11} tick={{ fill: '#9ca3af' }} />
              <Tooltip labelFormatter={v => new Date(Number(v) * 1000).toLocaleString()}
                contentStyle={{ backgroundColor: '#111827', border: '1px solid #374151', color: '#e5e7eb' }} />
              <Bar dataKey="other" name="Other completions" stackId="completed" fill="#34d399" isAnimationActive={false} />
              <Bar dataKey="failed" name="Failures" stackId="completed" fill="#f87171" isAnimationActive={false} />
            </BarChart>
          </ResponsiveContainer>
        </div>
      )}
      {data && data.points.length > 0 && (
        <details className="rounded-lg border border-gray-800 p-3 text-sm text-gray-300">
          <summary className="cursor-pointer focus-visible:outline focus-visible:outline-indigo-400">View completion counts by time bucket</summary>
          <div className="mt-3 overflow-x-auto">
            <table className="w-full text-left text-xs">
              <caption className="sr-only">Completion and failure counts by time bucket</caption>
              <thead><tr>{['Bucket start', 'Completed', 'Failed'].map(label => <th key={label} scope="col" className="px-3 py-2">{label}</th>)}</tr></thead>
              <tbody>{data.points.map(p => <tr key={p.timestamp} className="border-t border-gray-800">
                <th scope="row" className="px-3 py-2 font-normal">{new Date(p.timestamp * 1000).toLocaleString()}</th>
                <td className="px-3 py-2">{p.completed}</td>
                <td className="px-3 py-2">{p.failed}</td>
              </tr>)}</tbody>
            </table>
          </div>
        </details>
      )}
      {data && <p className="text-xs text-gray-400">Window: {new Date(data.from).toLocaleString()} – {new Date(data.until).toLocaleString()} (end exclusive). Delivery gaps and retention may limit coverage.</p>}
    </section>
  )
}
