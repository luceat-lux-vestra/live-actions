import { Card } from './Card'
import { formatSeconds } from '../utils/format'
import { Activity, Clock, Timer, TrendingUp, Layers } from 'lucide-react'

interface Props {
  running: number | null
  queued: number | null
  runningRuns: number | null
  queuedRuns: number | null
  avgQueueTime: number | null
  avgRunTime: number | null
  peakDemand: number | null
}

function RunJobCount({ runs, jobs }: { runs: number | null; jobs: number | null }) {
  return (
    <span className="flex flex-wrap items-baseline gap-x-1">
      {runs ?? '—'}
      {jobs !== null && <span className="text-xs font-normal text-gray-400">{' '}({jobs} {jobs === 1 ? 'job' : 'jobs'})</span>}
    </span>
  )
}

export function MetricsCards({ running, queued, runningRuns, queuedRuns, avgQueueTime, avgRunTime, peakDemand }: Props) {
  return (
    <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-5 mb-6">
      <MetricCard icon={Activity} label="Running" value={<RunJobCount runs={runningRuns} jobs={running} />} accent="emerald" />
      <MetricCard icon={Layers} label="Queued" value={<RunJobCount runs={queuedRuns} jobs={queued} />} accent={(queuedRuns ?? 0) > 0 || (queued ?? 0) > 0 ? 'amber' : 'default'} />
      <MetricCard icon={Clock} label="Avg Queue" value={avgQueueTime === null ? '—' : formatSeconds(avgQueueTime)} />
      <MetricCard icon={Timer} label="Avg Runtime" value={avgRunTime === null ? '—' : formatSeconds(avgRunTime)} />
      <MetricCard icon={TrendingUp} label="Peak Demand" value={peakDemand ?? '—'} />
    </div>
  )
}

function MetricCard({ icon: Icon, label, value, accent = 'default' }: {
  icon: typeof Activity
  label: string
  value: React.ReactNode
  accent?: 'emerald' | 'red' | 'amber' | 'blue' | 'default'
}) {
  return (
    <Card
      label={label}
      value={
        <span className="flex items-center gap-2">
          <Icon className="h-5 w-5 text-gray-600" />
          {value}
        </span>
      }
      accent={accent}
    />
  )
}
