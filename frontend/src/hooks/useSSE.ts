import { useEffect, useRef, useState } from 'react'
import type { MetricsUpdateEvent, WorkflowUpdateEvent } from '../api/types'

interface SSECallbacks {
  onStreamOpen?: () => void
  onMetricsUpdate?: (data: MetricsUpdateEvent) => void
  onWorkflowUpdate?: (data: WorkflowUpdateEvent) => void
  onExternalChecksUpdate?: () => void
  onCommitStatusesUpdate?: () => void
  onReviewActivityUpdate?: () => void
}

export function useSSE(callbacks: SSECallbacks) {
  const cbRef = useRef(callbacks)
  useEffect(() => {
    cbRef.current = callbacks
  })
  const [connected, setConnected] = useState(false)

  useEffect(() => {
    let es: EventSource | null = null
    let retryDelay = 1000
    let retryTimer: ReturnType<typeof setTimeout> | null = null
    let cancelled = false

    function connect() {
      if (cancelled) return
      const source = new EventSource('/events')
      es = source

      source.onopen = () => {
        if (cancelled || es !== source) return
        cbRef.current.onStreamOpen?.()
        setConnected(true)
        retryDelay = 1000 // reset backoff on successful connection
      }

      source.addEventListener('message', (e) => {
        if (cancelled || es !== source) return
        try {
          const outer = JSON.parse(e.data)
          // SSE can send either a raw object or a {type, data} wrapper
          if (typeof outer === 'object' && outer.type && outer.data) {
            const { type, data } = outer
            if (type === 'metrics_update') cbRef.current.onMetricsUpdate?.(data)
            if (type === 'workflow_update') cbRef.current.onWorkflowUpdate?.(data)
            if (type === 'external_checks_update') cbRef.current.onExternalChecksUpdate?.()
            if (type === 'commit_statuses_update') cbRef.current.onCommitStatusesUpdate?.()
            if (type === 'review_activity_update') cbRef.current.onReviewActivityUpdate?.()
          }
        } catch {
          // ignore unparseable messages (e.g. initial "connected" string)
        }
      })

      source.onerror = () => {
        if (cancelled || es !== source) return
        setConnected(false)
        source.close()
        es = null
        // Reconnect with exponential backoff (max 30s)
        retryTimer = setTimeout(connect, retryDelay)
        retryDelay = Math.min(retryDelay * 2, 30_000)
      }
    }

    connect()

    return () => {
      cancelled = true
      if (retryTimer) clearTimeout(retryTimer)
      es?.close()
      setConnected(false)
    }
  }, [])

  return { connected }
}
