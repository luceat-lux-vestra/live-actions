import type { CheckRunOption, CurrentIdentityOption, CurrentPRCoverage, CurrentPRSummary } from '../api/types'
import { currentIdentity } from '../api/currentPR'
import { remainingSampleTime, type CurrentProjectionResult } from '../hooks/useCurrentPRProjection'

// Existing history options are JSON numbers. Do not turn a rounded unsafe
// JavaScript number into an authoritative current repository or app identity.
export function combinedCurrentOptions(history: CheckRunOption[], current: CurrentIdentityOption[] = [], provider = false): CurrentIdentityOption[] {
  const choices = new Map<string, CurrentIdentityOption>()
  for (const item of history) {
    if (Number.isSafeInteger(item.id) && currentIdentity(String(item.id), provider)) choices.set(String(item.id), { id: String(item.id), label: item.label })
  }
  for (const item of current) {
    if (currentIdentity(item.id, provider)) choices.set(item.id, item)
  }
  return [...choices.values()].sort((a, b) => a.label.localeCompare(b.label) || a.id.localeCompare(b.id))
}

function countText(value: number, complete: boolean, fresh: boolean) {
  if (!fresh || (!complete && value === 0)) return '—'
  return complete ? String(value) : `${value} sampled (partial)`
}
function Count({ label, value, complete, fresh }: { label: string; value: number; complete: boolean; fresh: boolean }) {
  return <div className="rounded-xl border border-gray-800 bg-gray-900 p-4">
    <p className="text-xs uppercase tracking-wide text-gray-400">{label}</p>
    <p className="mt-1 text-2xl font-semibold tabular-nums text-gray-100">{countText(value, complete, fresh)}</p>
  </div>
}
function Coverage({ coverage, fresh, ttl, asOf }: { coverage: CurrentPRCoverage; fresh: boolean; ttl: number; asOf: string }) {
  return <div className="space-y-1 text-xs text-gray-400">
    <p role="status" className={fresh && coverage.complete ? 'text-emerald-400' : 'text-amber-400'}>
      {fresh && coverage.complete ? 'Complete sampled scope' : !fresh && coverage.oldest_sample ? 'Sample expired — current counts unknown' : 'Incomplete sampled scope — current total unknown'}
    </p>
    <p>{fresh ? 'Sample coverage: ' : 'At the last API read: '}{coverage.fresh_repositories}/{coverage.repositories} repositories qualified; {coverage.unknown_repositories} unknown. {coverage.fresh_heads}/{coverage.known_heads} known distinct HEADs qualified.</p>
    {coverage.truncated && <p>Scope truncated: additional repositories are unqualified.</p>}
    <p>Oldest sample: {coverage.oldest_sample ? new Date(coverage.oldest_sample).toLocaleString() : 'Not sampled'}; expiry {Math.round(ttl / 60)} min. API read as of {new Date(asOf).toLocaleString()}.</p>
    <p>Counts are sampled from open pull-request HEADs in the admitted repository scope at different observation times. A partial sampled count is not a live lower bound; this is not continuous provider activity or organization-wide coverage.</p>
  </div>
}
type EnabledSummary = Extract<CurrentPRSummary, { enabled: true }>

function CurrentCheckRows({ data, fresh }: { data: EnabledSummary; fresh: boolean }) {
  const c = data.checks
  return <>
    {!data.app_ownership_current && <p className="text-xs text-amber-400">Current app ownership evidence unavailable; check coverage cannot be complete.</p>}
    <p className="text-xs text-gray-400">Repository, provider and native Actions filters apply here; the retained native status filter does not. Pending is not running.</p>
    {fresh && c.timing_unavailable > 0 && <p className="text-xs text-gray-400">{c.timing_unavailable} lifecycle samples have no qualified duration.</p>}
    {fresh && data.active_checks.length > 0 && <div className="overflow-x-auto rounded-lg border border-gray-800">
      <table aria-label="Current sampled active checks" className="w-full text-left text-sm text-gray-200"><thead className="bg-gray-900 text-xs text-gray-400"><tr>{['Repository / PR', 'HEAD', 'Check', 'Provider', 'Status'].map(label => <th key={label} scope="col" className="px-3 py-2">{label}</th>)}</tr></thead>
        <tbody>{data.active_checks.map(row => <tr key={`${row.repository_id}:${row.head_sha}:${row.node_id}`} className="border-t border-gray-800">
          <td className="px-3 py-2">{row.repository} {row.pr_numbers.map(n => `#${n}`).join(', ')}</td><td className="px-3 py-2 font-mono" title={row.head_sha}>{row.head_sha.slice(0, 12)}</td><td className="px-3 py-2">{row.name}</td><td className="px-3 py-2">{row.provider}</td><td className="px-3 py-2">{row.status}</td>
        </tr>)}</tbody>
      </table>
    </div>}
    {fresh && c.running + c.pending > data.active_checks.length && <p className="text-xs text-gray-400">Current active preview limited to 25 sampled checks.</p>}
    {fresh && c.complete && c.running + c.pending === 0 && <p className="text-xs text-gray-400">No active checks in this complete sample.</p>}
  </>
}
function CurrentStatusRows({ data, fresh }: { data: EnabledSummary; fresh: boolean }) {
  const c = data.commit_statuses
  return <>
    <p className="text-xs text-gray-400">Repository filter applies here. Retained context and native state filters do not. Status contexts cannot distinguish running from queued, and are not check-provider counts.</p>
    {fresh && data.pending_statuses.length > 0 && <div className="overflow-x-auto rounded-lg border border-gray-800">
      <table aria-label="Current sampled pending statuses" className="w-full text-left text-sm text-gray-200"><thead className="bg-gray-900 text-xs text-gray-400"><tr>{['Repository', 'HEAD', 'Context', 'State'].map(label => <th key={label} scope="col" className="px-3 py-2">{label}</th>)}</tr></thead>
        <tbody>{data.pending_statuses.map(row => <tr key={`${row.repository_id}:${row.head_sha}:${row.node_id}`} className="border-t border-gray-800"><td className="px-3 py-2">{row.repository}</td><td className="px-3 py-2 font-mono" title={row.head_sha}>{row.head_sha.slice(0, 12)}</td><td className="px-3 py-2">{row.context}</td><td className="px-3 py-2">{row.state}</td></tr>)}</tbody>
      </table>
    </div>}
    {fresh && c.pending > data.pending_statuses.length && <p className="text-xs text-gray-400">Current pending preview limited to 25 sampled statuses.</p>}
    {fresh && c.complete && c.pending === 0 && <p className="text-xs text-gray-400">No pending statuses in this complete sample.</p>}
  </>
}

function SampledOverview({ data, elapsed, source }: { data: EnabledSummary; elapsed: number; source: 'checks' | 'statuses' }) {
  const c = source === 'checks' ? data.checks : data.commit_statuses
  const fresh = remainingSampleTime(data, c, elapsed) > 0
  return <>
    <div className="grid grid-cols-2 gap-3 sm:grid-cols-3">
      {source === 'checks' && <Count label="Running" value={c.running} complete={c.complete} fresh={fresh} />}
      <Count label="Pending" value={c.pending} complete={c.complete} fresh={fresh} />
      <Count label="Terminal" value={c.terminal} complete={c.complete} fresh={fresh} />
    </div>
    <Coverage coverage={c} fresh={fresh} ttl={data.freshness_seconds} asOf={data.as_of} />
    {source === 'checks' ? <CurrentCheckRows data={data} fresh={fresh} /> : <CurrentStatusRows data={data} fresh={fresh} />}
  </>
}

export function CurrentPROverview({ projection, source }: { projection: CurrentProjectionResult; source: 'checks' | 'statuses' }) {
  const result = projection.current
  const data = result?.data
  const title = source === 'checks' ? 'Current open-PR check runs' : 'Current open-PR commit statuses'
  return <section aria-label={title} className="space-y-2 rounded-lg border border-indigo-900/70 p-3">
    <h2 className="text-sm font-semibold text-gray-100">{title}</h2>
    {data?.enabled && result ? <SampledOverview data={data} elapsed={result.age.elapsed} source={source} /> : <p role="status" className="text-xs text-amber-400">
      {projection.error ? 'Current projection unavailable. Counts unknown.' : data?.enabled === false ? 'Current projection disabled. Counts unknown.' : 'Current projection not yet available. Counts unknown.'}
      {' '}Retained evidence below is not a live total. {projection.error && <button type="button" className="underline" onClick={projection.retry}>Retry current overview</button>}
    </p>}
  </section>
}
