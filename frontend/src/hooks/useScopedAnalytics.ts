import { useCallback, useState } from 'react'
import type { Period } from '../api/types'
import { useQueuedRefresh } from './useQueuedRefresh'

// Reuse one-at-a-time local refresh and cancellation; every displayed result
// belongs to the selected repository and time period.
export const useScopedAnalytics = <T,>(
  ready: boolean,
  repo: string,
  period: Period,
  fetchData: (period: Period, repo: string, signal?: AbortSignal) => Promise<T>,
) => {
  const key = JSON.stringify([repo, period])
  const [result, setResult] = useState<{ key: string; data: T } | null>(null)
  const [errorKey, setErrorKey] = useState<string | null>(null)
  const load = useCallback(async (signal: AbortSignal) => {
    try {
      const data = await fetchData(period, repo, signal)
      if (signal.aborted) return
      setResult({ key, data })
      setErrorKey(null)
    } catch {
      if (!signal.aborted) setErrorKey(key)
    }
  }, [fetchData, period, repo, key])
  // Preserve the former 30-second periodic analytics refresh; no provider
  // polling and no additional interval beside the shared queued refresh.
  useQueuedRefresh(ready, load, 0, false, 0)
  const error = ready && errorKey === key
  const data = ready && !error && result?.key === key ? result.data : null
  return { data, error }
}
