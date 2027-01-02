import { useCallback, useState } from 'react'
import { getExternalCheckVerification } from '../api/client'
import type { ExternalCheckVerificationResponse, ExternalCheckVerification } from '../api/types'
import { useClientClockLabel } from '../hooks/useClientClock'
import { useQueuedRefresh } from '../hooks/useQueuedRefresh'

export interface CheckVerificationTarget {
  repositoryId: number
  checkRunId: number
  name: string
  lastReceivedAt: string
  observationId: number
  observationRevision: number
  appId?: number
  headSha?: string
}

interface VerificationPanelProps {
  target: CheckVerificationTarget
  ready: boolean
  refreshSignal: number
  connected: boolean
  panelId: string
}

type VerificationResult = { response: ExternalCheckVerificationResponse } | { error: true }
const buttonClass = 'rounded border border-gray-700 px-2 py-1 text-xs text-indigo-300 hover:bg-gray-800 focus-visible:outline focus-visible:outline-2 focus-visible:outline-indigo-400 disabled:opacity-40'

function timeLabel(value: string) {
  const instant = new Date(value)
  return <time dateTime={value} title={value}>{instant.toLocaleString()}</time>
}

// The backend only returns snapshots tied to the retained source revision.
// The visible row can itself have changed while its local read was pending.
function matchesTarget(snapshot: ExternalCheckVerification, target: CheckVerificationTarget): boolean {
  const observed = Date.parse(target.lastReceivedAt)
  const sourceReceipt = Date.parse(snapshot.last_received_at)
  return typeof snapshot.head_sha === 'string' && typeof snapshot.status === 'string' &&
    typeof snapshot.conclusion === 'string' && Number.isSafeInteger(snapshot.observation_revision) &&
    Number.isSafeInteger(snapshot.observation_id) && snapshot.observation_revision >= snapshot.observation_id &&
    snapshot.repository_id === target.repositoryId && snapshot.check_run_id === target.checkRunId &&
    Number.isFinite(observed) && Number.isFinite(sourceReceipt) && sourceReceipt === observed &&
    snapshot.observation_id === target.observationId && snapshot.observation_revision === target.observationRevision &&
    (target.appId === undefined || snapshot.app_id === target.appId) &&
    (target.headSha === undefined || snapshot.head_sha.toLowerCase() === target.headSha.toLowerCase())
}

function VerificationPanel({ target, ready, refreshSignal, connected, panelId }: VerificationPanelProps) {
  const [result, setResult] = useState<VerificationResult | null>(null)
  const [retry, setRetry] = useState(0)
  const { repositoryId, checkRunId } = target
  const load = useCallback(async (signal: AbortSignal) => {
    try {
      const response = await getExternalCheckVerification(repositoryId, checkRunId, signal)
      if (!response || typeof response.enabled !== 'boolean' || !('verification' in response)) {
        throw new Error('Invalid verification response.')
      }
      if (!signal.aborted) setResult({ response })
    } catch {
      if (!signal.aborted) setResult({ error: true })
    }
  }, [repositoryId, checkRunId])
  useQueuedRefresh(ready, load, refreshSignal, connected, retry)

  const response = result && 'response' in result ? result.response : null
  const snapshot = response?.enabled === true ? response.verification : null
  const due = Date.parse(response?.recheck_due_at ?? '')
  const expires = Date.parse(response?.expires_at ?? response?.recheck_due_at ?? '')
  const verified = Date.parse(snapshot?.verified_at ?? '')
  const snapshotAge = useClientClockLabel((now) => Number.isFinite(expires) && now >= expires ? 'stale' : Number.isFinite(due) && now >= due ? 'due' : 'verified', Boolean(snapshot))
  const usable = snapshot && matchesTarget(snapshot, target) && Number.isFinite(verified) && Number.isFinite(due) && Number.isFinite(expires) && due >= verified && expires >= verified
  return (
    <section id={panelId} aria-label={`GitHub API snapshot for ${target.name}`} className="mt-2 min-w-48 space-y-2 rounded border border-gray-700 bg-gray-900 p-2 text-xs text-gray-300">
      <h3 className="font-semibold text-indigo-300">GitHub API snapshot</h3>
      <p className="text-gray-400">Separate from observed webhook counts. This is not a live provider execution count; reload reads retained data only.</p>
      {!result && <p role="status">Loading retained verification…</p>}
      {result && 'error' in result && <p role="alert" className="text-amber-400">Verification could not be loaded.</p>}
      {response?.enabled === false && <p role="status">Verification disabled.</p>}
      {response?.enabled === true && !snapshot && <p role="status">Unverified for this observation revision.</p>}
      {snapshot && !usable && <p role="status" className="text-amber-400">No matching verification for the displayed observation.</p>}
      {usable && (
        <>
          <p role="status" className={snapshotAge !== 'verified' ? 'text-amber-400' : 'text-gray-200'}>
            {snapshotAge === 'stale' ? (response?.expires_at ? 'Expired snapshot · last confirmed' : 'Stale snapshot · recheck due') : snapshotAge === 'due' ? 'Verified snapshot · recheck eligible' : 'Verified snapshot'}
          </p>
          <dl className="space-y-1">
            <div className="flex flex-wrap gap-1"><dt className="text-gray-400">API status:</dt><dd>{snapshot.status.replace(/_/g, ' ')}</dd></div>
            {snapshot.conclusion && <div className="flex flex-wrap gap-1"><dt className="text-gray-400">API conclusion:</dt><dd>{snapshot.conclusion.replace(/_/g, ' ')}</dd></div>}
            {snapshot.pr_scope && <div className="flex flex-wrap gap-1"><dt className="text-gray-400">PR scope:</dt><dd>{snapshot.pr_scope.replace(/_/g, " ")}</dd></div>}
            <div className="flex flex-wrap gap-1"><dt className="text-gray-400">Verified at:</dt><dd>{timeLabel(snapshot.verified_at)}</dd></div>
            {response?.recheck_due_at && <div className="flex flex-wrap gap-1"><dt className="text-gray-400">Recheck eligible at:</dt><dd>{timeLabel(response.recheck_due_at)}</dd></div>}
            <div className="flex flex-wrap gap-1"><dt className="text-gray-400">Source observation revision:</dt><dd>{snapshot.observation_revision}</dd></div>
            <div className="flex flex-wrap gap-1"><dt className="text-gray-400">Source receipt:</dt><dd>{timeLabel(snapshot.last_received_at)}</dd></div>
          </dl>
          {snapshotAge === 'stale' && <p className="text-gray-400">Showing the last successful API snapshot, not a new verification.</p>}
        </>
      )}
      {result && <button type="button" className={buttonClass} onClick={() => setRetry((value) => value + 1)}>Refresh snapshot</button>}
    </section>
  )
}

export function ExternalCheckVerification({ target, expanded, onToggle, ...panelProps }: VerificationPanelProps & {
  expanded: boolean
  onToggle: () => void
}) {
  // JavaScript cannot represent every SQLite int64 exactly. Do not issue
  // an identity lookup if the selected row cannot be addressed safely.
  const valid = Number.isSafeInteger(target.repositoryId) && Number.isSafeInteger(target.checkRunId) &&
    Number.isSafeInteger(target.observationId) && Number.isSafeInteger(target.observationRevision) &&
    target.repositoryId > 0 && target.checkRunId > 0 && target.observationId > 0 &&
    target.observationRevision >= target.observationId && Number.isFinite(Date.parse(target.lastReceivedAt))
  return (
    <>
      <button type="button" className={buttonClass} aria-label={`Inspect API snapshot for ${target.name}`} aria-expanded={expanded} aria-controls={expanded ? panelProps.panelId : undefined}
        disabled={!valid} onClick={onToggle}>{expanded ? 'Hide snapshot' : 'View API snapshot'}</button>
      {expanded && valid && <VerificationPanel {...panelProps} target={target}
        key={JSON.stringify([target.repositoryId, target.checkRunId, target.lastReceivedAt, target.observationId, target.observationRevision, target.appId, target.headSha])} />}
    </>
  )
}
