import { useCallback, useEffect, useState } from 'react'
import { getCurrentPRSummary } from '../api/client'
import type { CurrentPRCoverage, CurrentPRSummary } from '../api/types'
import { useQueuedRefresh } from './useQueuedRefresh'

interface ProjectionResult { key: string; data: CurrentPRSummary; received: number }

export function remainingSampleTime(data: Extract<CurrentPRSummary, { enabled: true }>, coverage: CurrentPRCoverage, received: number) {
  if (!coverage.oldest_sample) return 0
  return data.freshness_seconds * 1000 - (Date.parse(data.as_of) - Date.parse(coverage.oldest_sample)) - (performance.now() - received)
}

export function useCurrentPRProjection(ready: boolean, refreshSignal: number, connected: boolean, repositoryId: string, appId: string, includeNative: boolean) {
  const key = JSON.stringify([repositoryId, appId, includeNative])
  const [result, setResult] = useState<ProjectionResult | null>(null)
  const [errorKey, setErrorKey] = useState<string | null>(null)
  const [retry, setRetry] = useState(0)
  const [, setExpiryTick] = useState(0)
  const load = useCallback(async (signal: AbortSignal) => {
    const requestedAt = performance.now()
    try {
      const data = await getCurrentPRSummary(repositoryId, appId, includeNative, signal)
      if (!signal.aborted) {
        setResult({ key, data, received: requestedAt })
        setErrorKey(null)
      }
    } catch {
      if (!signal.aborted) setErrorKey(key)
    }
  }, [key, repositoryId, appId, includeNative])
  useQueuedRefresh(ready, load, refreshSignal, connected, retry)
  const current = ready && result?.key === key && errorKey !== key ? result : null
  useEffect(() => {
    if (!current?.data.enabled) return
    const data = current.data
    const times = [data.checks, data.commit_statuses].map(c => remainingSampleTime(data, c, current.received)).filter(t => t > 0)
    // A browser may sit between refreshes. Expire even without an SSE signal;
    // this local timer never dispatches any request.
    const timers = times.map(t => setTimeout(() => setExpiryTick(n => n + 1), Math.min(Math.ceil(t) + 1, 2147483647)))
    return () => timers.forEach(clearTimeout)
  }, [current])
  return { current, error: errorKey === key, retry: () => setRetry(n => n + 1) }
}
export type CurrentProjectionResult = ReturnType<typeof useCurrentPRProjection>
