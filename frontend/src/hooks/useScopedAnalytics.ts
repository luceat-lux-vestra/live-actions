import { useCallback, useState } from 'react'
import type { Period } from '../api/types'
import { describeRequestError } from '../api/requestError'
import { useQueuedRefresh } from './useQueuedRefresh'

type Scope = { ready: boolean; key: string }
type AnalyticsState<T> = { scope: Scope; data: T | null; failure: string | null }

const visibleAnalytics = <T,>(state: AnalyticsState<T>, active: boolean) => {
  const errorReason = active ? state.failure : null
  // A failed refresh makes the selected scope unknown until it succeeds;
  // last-good counts are not evidence of current activity.
  const data = active && errorReason === null ? state.data : null
  return { data, error: errorReason !== null, errorReason }
}

// Reuse one-at-a-time local refresh and cancellation; every displayed result
// belongs to the current uninterrupted repository and time-period selection.
export const useScopedAnalytics = <T,>(
  ready: boolean,
  repo: string,
  period: Period,
  fetchData: (period: Period, repo: string, signal?: AbortSignal) => Promise<T>,
) => {
  const key = JSON.stringify([repo, period])
  const [state, setState] = useState<AnalyticsState<T>>({
    scope: { ready, key }, data: null, failure: null,
  })
  const scopeChanged = state.scope.ready !== ready || state.scope.key !== key
  if (scopeChanged) {
    // Reset during render, before the new scope commits. Revisiting a key
    // (or re-enabling readiness) must start a new generation, not a cache hit.
    setState({ scope: { ready, key }, data: null, failure: null })
  }
  const scope = state.scope
  const load = useCallback(async (signal: AbortSignal) => {
    try {
      const data = await fetchData(period, repo, signal)
      if (signal.aborted) return
      setState(previous => previous.scope === scope ? { scope, data, failure: null } : previous)
    } catch (error) {
      if (!signal.aborted) {
        const failure = describeRequestError(error)
        setState(previous => previous.scope === scope ? { ...previous, failure } : previous)
      }
    }
  }, [fetchData, period, repo, scope])
  // Preserve the former 30-second periodic analytics refresh; no provider
  // polling and no additional interval beside the shared queued refresh.
  useQueuedRefresh(ready, load, 0, false, 0)
  return visibleAnalytics(state, ready && !scopeChanged)
}
