import { useSyncExternalStore } from 'react'

// One browser timer, regardless of the number of visible time labels.
const CLOCK_INTERVAL_MS = 1_000
const listeners = new Set<() => void>()
let timer: ReturnType<typeof setInterval> | undefined
let now = Date.now()

function tick() {
  now = Date.now()
  for (const listener of listeners) listener()
}

function stopTimer() {
  if (timer !== undefined) clearInterval(timer)
  timer = undefined
}

function syncTimer() {
  if (document.hidden || listeners.size === 0) {
    stopTimer()
    return
  }
  if (timer === undefined) {
    tick()
    timer = setInterval(tick, CLOCK_INTERVAL_MS)
  }
}

function subscribe(listener: () => void) {
  listeners.add(listener)
  if (listeners.size === 1) {
    document.addEventListener('visibilitychange', syncTimer)
  }
  syncTimer()
  return () => {
    listeners.delete(listener)
    if (listeners.size === 0) {
      document.removeEventListener('visibilitychange', syncTimer)
      stopTimer()
    }
  }
}

function subscribeStatic() {
  return () => {}
}

// Subscribe to the formatted string rather than the raw clock. React skips
// rendering a cell if its display unit has not changed (e.g. "2m ago").
export function useClientClockLabel(format: (now: number) => string, live: boolean): string {
  return useSyncExternalStore(live ? subscribe : subscribeStatic, () => format(now))
}
