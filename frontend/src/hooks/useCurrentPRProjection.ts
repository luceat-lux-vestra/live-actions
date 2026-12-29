import { useCallback, useEffect, useState } from 'react'
import type { Dispatch, SetStateAction } from 'react'
import { getCurrentPRSummary } from '../api/client'
import type { CurrentPRCoverage, CurrentPRSummary } from '../api/types'
import { useQueuedRefresh } from './useQueuedRefresh'

type EnabledSummary = Extract<CurrentPRSummary, { enabled: true }>
interface LocalClock { monotonic: number; wall: number }
interface SampleAge { elapsed: number; observedAt: LocalClock }
interface ProjectionResult { key: string; data: CurrentPRSummary; age: SampleAge }

const readClock = (): LocalClock => ({ monotonic: performance.now(), wall: Date.now() })

// The monotonic clock resists wall-clock changes but may suspend during OS
// sleep. The greater elapsed delta is conservative; accumulating observed
// intervals also prevents a later wall-clock rollback from reviving a sample.
function advanceAge(age: SampleAge): SampleAge {
  const now = readClock()
  return { elapsed: age.elapsed + Math.max(0, now.monotonic - age.observedAt.monotonic, now.wall - age.observedAt.wall), observedAt: now }
}

function sampleLifetime(data: EnabledSummary, coverage: CurrentPRCoverage) {
  if (!coverage.oldest_sample) return 0
  return data.freshness_seconds * 1000 - (Date.parse(data.as_of) - Date.parse(coverage.oldest_sample))
}

export function remainingSampleTime(data: EnabledSummary, coverage: CurrentPRCoverage, elapsed: number) {
  return sampleLifetime(data, coverage) - elapsed
}

function crossedExpiry(data: EnabledSummary, previous: SampleAge, next: SampleAge) {
  return [data.checks, data.commit_statuses].some(coverage => {
    const lifetime = sampleLifetime(data, coverage)
    return previous.elapsed < lifetime && next.elapsed >= lifetime
  })
}

// Observe local age separately from the projection request lifecycle.
function useObservedProjectionAge(current: ProjectionResult | null, setResult: Dispatch<SetStateAction<ProjectionResult | null>>) {
  const observedAge = current?.data.enabled ? advanceAge(current.age) : null
  // Expiry observed by an unrelated render is also irreversible for this
  // generation. The guarded adjustment converges before children render.
  if (current?.data.enabled && observedAge && crossedExpiry(current.data, current.age, observedAge)) {
    setResult({ ...current, age: observedAge })
  }

  useEffect(() => {
    if (!current?.data.enabled) return
    const data = current.data
    const age = advanceAge(current.age)
    // A sample can cross its deadline after render but before effect setup.
    // Commit that expiry before deciding whether any observer is needed.
    if (crossedExpiry(data, current.age, age)) {
      setResult(previous => previous === current ? { ...previous, age } : previous)
      return
    }
    const times = [data.checks, data.commit_statuses].map(c => remainingSampleTime(data, c, age.elapsed)).filter(t => t > 0)
    if (times.length === 0) return
    const observe = () => setResult(previous => previous === current ? { ...previous, age: advanceAge(previous.age) } : previous)
    // Resume events re-evaluate local freshness immediately. The bounded
    // timer handles clock suspension even if no visibility/focus event arrives.
    // Neither path dispatches any local or provider request.
    const timer = setTimeout(observe, Math.min(5000, Math.ceil(Math.min(...times)) + 1))
    window.addEventListener('focus', observe)
    window.addEventListener('pageshow', observe)
    document.addEventListener('visibilitychange', observe)
    return () => {
      clearTimeout(timer)
      window.removeEventListener('focus', observe)
      window.removeEventListener('pageshow', observe)
      document.removeEventListener('visibilitychange', observe)
    }
  }, [current, setResult])
  return current && observedAge ? { ...current, age: observedAge } : current
}

export function useCurrentPRProjection(ready: boolean, refreshSignal: number, connected: boolean, repositoryId: string, appId: string, includeNative: boolean) {
  const key = JSON.stringify([repositoryId, appId, includeNative])
  const [result, setResult] = useState<ProjectionResult | null>(null)
  const [errorKey, setErrorKey] = useState<string | null>(null)
  const [retry, setRetry] = useState(0)
  const load = useCallback(async (signal: AbortSignal) => {
    const requestedAt = readClock()
    try {
      const data = await getCurrentPRSummary(repositoryId, appId, includeNative, signal)
      if (!signal.aborted) {
        setResult({ key, data, age: { elapsed: 0, observedAt: requestedAt } })
        setErrorKey(null)
      }
    } catch {
      if (!signal.aborted) setErrorKey(key)
    }
  }, [key, repositoryId, appId, includeNative])
  useQueuedRefresh(ready, load, refreshSignal, connected, retry)
  const current = ready && result?.key === key && errorKey !== key ? result : null
  const observed = useObservedProjectionAge(current, setResult)
  return { current: observed, error: errorKey === key, retry: () => setRetry(n => n + 1) }
}
export type CurrentProjectionResult = ReturnType<typeof useCurrentPRProjection>
