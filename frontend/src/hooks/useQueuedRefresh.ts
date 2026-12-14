import { useEffect, useRef } from 'react'

/**
 * Run one request batch at a time for the current query. Refresh triggers
 * arriving while busy coalesce into one trailing batch, rather than aborting
 * the active request. A new query or unmount cancels the old generation.
 * The caller must memoize load and ignore results after signal.aborted.
 */
export function useQueuedRefresh(
  ready: boolean,
  load: (signal: AbortSignal) => Promise<void>,
  refreshSignal: number,
  connected: boolean,
  retry: number,
  { refreshOnDisconnect = true, generationKey = 0 }: { refreshOnDisconnect?: boolean; generationKey?: number } = {},
) {
  const requestRef = useRef<(() => void) | null>(null)
  const previous = useRef({ refreshSignal, connected, retry, generationKey })

  useEffect(() => {
    if (!ready) return
    const controller = new AbortController()
    let busy = false
    let queued = false
    let timer: ReturnType<typeof setTimeout> | undefined
    const scheduleFallback = () => {
      clearTimeout(timer)
      if (!controller.signal.aborted) timer = setTimeout(request, 30_000)
    }
    async function run() {
      if (controller.signal.aborted) return
      if (busy) {
        queued = true
        return
      }
      busy = true
      try {
        do {
          queued = false
          await load(controller.signal)
        } while (queued && !controller.signal.aborted)
      } finally {
        busy = false
        // Poll only after an idle interval. Live invalidations and retries
        // already refreshed the data; do not schedule a redundant batch.
        scheduleFallback()
      }
    }
    const request = () => {
      clearTimeout(timer)
      void run()
    }
    requestRef.current = request
    request()
    return () => {
      clearTimeout(timer)
      controller.abort()
      requestRef.current = null
    }
  }, [ready, load, generationKey])

  useEffect(() => {
    const old = previous.current
    previous.current = { refreshSignal, connected, retry, generationKey }
    // The generation effect has already started a fresh request.
    if (old.generationKey !== generationKey) return
    const connectionRefresh = old.connected !== connected && (connected || refreshOnDisconnect)
    if (old.refreshSignal !== refreshSignal || connectionRefresh || old.retry !== retry) {
      requestRef.current?.()
    }
  }, [refreshSignal, connected, retry, refreshOnDisconnect, generationKey])
}
