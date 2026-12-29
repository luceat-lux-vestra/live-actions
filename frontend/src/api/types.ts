export type JobStatus =
  | 'queued'
  | 'in_progress'
  | 'completed'
  | 'waiting'
  | 'requested'
  | 'cancelled'

export interface WorkflowRun {
  run_attempt?: number
  id: number
  name: string
  status: JobStatus
  html_url: string
  display_title: string
  conclusion: string
  created_at: string
  run_started_at: string
  updated_at: string
  repository_name: string
}

export interface WorkflowJob {
  run_attempt?: number
  id: number
  name: string
  status: JobStatus
  labels: string[]
  html_url: string
  conclusion: string
  created_at: string
  started_at: string
  completed_at: string
  run_id: number
}

export interface Pagination {
  current_page: number
  total_pages: number
  total_count: number
  page_size: number
  has_next: boolean
  has_previous: boolean
}

export interface WorkflowRunsResponse {
  workflow_runs: WorkflowRun[]
  pagination: Pagination
}

export interface WorkflowJobsResponse {
  workflow_jobs: WorkflowJob[]
}

export interface MetricsUpdateEvent {
  running_jobs: number
  queued_jobs: number
  running_runs?: number
  queued_runs?: number
  timestamp: string
  epoch?: string
  revision?: number
}

export interface WorkflowUpdateEvent {
  type: 'run' | 'job'
  action: string
  id: number
  status: string
  timestamp: string
  workflow_job?: WorkflowJob
  workflow_run?: WorkflowRun
}

export interface TimeSeriesEntry {
  metric: Record<string, string>
  values: [number, string][]
}

export interface TimeSeriesData {
  status: string
  data: {
    resultType: string
    result: TimeSeriesEntry[]
  }
}

export interface MetricsResponse {
  job_counts_epoch?: string
  job_counts_revision?: number
  current_metrics: Record<string, number>
  time_series: {
    running_jobs: TimeSeriesData
    queued_jobs: TimeSeriesData
  }
}

export type Period = 'hour' | 'day' | 'week' | 'month'

export interface FailingJob {
  name: string
  html_url: string
  failures: number
  total: number
  failure_rate: number
}

export interface FailureAnalyticsSummary {
  total_completed: number
  total_failed: number
  total_cancelled: number
  failure_rate: number
  top_failing_jobs: FailingJob[]
}

export interface FailureTrendPoint {
  timestamp: number
  failures: number
  successes: number
  cancelled: number
}

export interface FailureAnalyticsResponse {
  summary: FailureAnalyticsSummary
  trend: FailureTrendPoint[]
}

export interface LabelDemandSummary {
  label: string
  total_jobs: number
  running: number
  queued: number
  avg_queue_seconds: number
}

export interface LabelDemandTrendPoint {
  timestamp: number
  label: string
  count: number
}

export interface LabelDemandResponse {
  summary: LabelDemandSummary[]
  trend: LabelDemandTrendPoint[]
}

export interface RepositoriesResponse {
  repositories: string[]
}

export interface CheckRunOption {
  id: number
  label: string
}

export interface CheckRunOptions {
  repositories: CheckRunOption[]
  providers: CheckRunOption[]
  truncated: boolean
}

export interface CheckRunQuery {
  repositoryId: string
  appId: string
  status: string
  beforeId: string
  includeNative: boolean
}

export interface CheckRunState {
  observation_revision: number
  first_observation_id: number
  last_received_at: string
  ordering_uncertain: boolean
  observation: {
    id: number
    event: {
      repository: { id: number; full_name: string }
      check_run: {
        id: number
        name: string
        head_sha: string
        status: string
        conclusion: string
        details_url: string
        html_url: string
        started_at: string | null
        completed_at: string | null
        app: { id: number; name: string; slug: string; owner?: { login: string } | null } | null
        pull_requests: { number: number; base: { repo: { id: number; full_name: string } } }[] | null
      }
    }
  }
}

/** A retained GitHub API snapshot, never webhook history or runner activity. */
export interface ExternalCheckVerification {
  repository_id: number
  check_run_id: number
  app_id: number
  head_sha: string
  first_observation_id: number
  observation_id: number
  observation_revision: number
  last_received_at: string
  verified_at: string
  status: string
  conclusion: string
  started_at: string | null
  completed_at: string | null
  pr_scope?: "current_open_head" | "obsolete" | "unassociated" | "unknown"
  pr_list_complete?: boolean
  pull_requests?: { number: number; repository_id: number; state: "open" | "closed"; head_sha: string; merged_at?: string; merge_state_known?: boolean }[]
}

export interface ExternalCheckVerificationResponse {
  enabled: boolean
  verification: ExternalCheckVerification | null
  recheck_due_at?: string
  expires_at?: string
}

export interface CheckRunStatesResponse {
  checks: CheckRunState[]
  next_before_id: number
}

export interface CommitStatusQuery {
  repositoryId: string
  context: string
  state: string
  beforeId: string
}

export interface CommitStatusState {
  first_observation_id: number
  last_received_at: string
  event: {
    id: number
    repository: { id: number; full_name: string }
    sha: string
    context: string
    state: string
    description: string
    target_url: string
    created_at: string
    updated_at: string | null
    sender: { id: number; login: string } | null
  }
}

export interface CommitStatusStatesResponse {
  statuses: CommitStatusState[]
  next_before_id: number
}

export interface ReviewActivity {
  id: number
  repository: { id: number; full_name: string }
  pr: number
  provider: string
  actor: string
  kind: string
  mode: string
  event_type: string
  source_id: number
  occurred_at: string
  received_at: string
}

export interface ReviewActivityResponse {
  activity: ReviewActivity[]
  next_before_id: number
}

export interface ExternalActiveCheck {
  repository_id: number
  check_run_id: number
  repository: string
  name: string
  provider: string
  native_status: string
  category: 'running' | 'pending' | 'stale' | 'unknown'
  current_category?: 'running' | 'pending' | 'api_completed' | 'obsolete' | 'last_terminal' | 'last_nonterminal' | 'last_obsolete' | 'running_scope_unproven' | 'pending_scope_unproven' | 'unverified'
  current_verified_at?: string
  started_at: string | null
  observed_at: string
  last_received_at: string
  observation_id: number
  observation_revision: number
}

export interface ExternalCurrentCheckSummary {
  running: number
  pending: number
  running_scope_unproven: number
  pending_scope_unproven: number
  api_completed: number
  obsolete: number
  last_confirmed_terminal: number
  last_confirmed_nonterminal: number
  last_confirmed_obsolete: number
  unverified: number
  freshness_seconds: number
  as_of: string
}

export interface ExternalCheckSummary {
  running: number
  pending: number
  stale: number
  unknown: number
  completed: number
  active: ExternalActiveCheck[]
  current?: ExternalCurrentCheckSummary
}

// Current open-PR projection is a separate sampled population. Stable
// database identities are decimal strings; GraphQL node IDs remain opaque.
export interface CurrentPRCoverage {
  running: number
  pending: number
  terminal: number
  repositories: number
  fresh_repositories: number
  unknown_repositories: number
  known_heads: number
  fresh_heads: number
  timing_unavailable: number
  complete: boolean
  truncated: boolean
  oldest_sample: string | null
}

export interface CurrentIdentityOption { id: string; label: string }
export interface CurrentCheckPreview {
  repository_id: string
  repository: string
  head_sha: string
  pr_numbers: number[]
  node_id: string
  name: string
  app_id: string
  provider: string
  status: string
}
export interface CurrentStatusPreview {
  repository_id: string
  repository: string
  head_sha: string
  node_id: string
  context: string
  state: string
}
export type CurrentPRSummary = { enabled: false } | {
  enabled: true
  as_of: string
  freshness_seconds: number
  checks: CurrentPRCoverage
  commit_statuses: CurrentPRCoverage
  active_checks: CurrentCheckPreview[]
  pending_statuses: CurrentStatusPreview[]
  providers: CurrentIdentityOption[]
  repository_options: CurrentIdentityOption[]
  app_ownership_current: boolean
}

export interface ExternalCheckHistoryPoint {
  timestamp: number
  completed: number
  failed: number
}

export interface ExternalCheckHistory {
  from: string
  until: string
  bucket_seconds: number
  completed: number
  failed: number
  duration_samples: number
  avg_duration_seconds: number | null
  points: ExternalCheckHistoryPoint[]
}

export interface CommitStatusSummary {
  pending: number
  stale: number
  success: number
  failure: number
  error: number
  unknown: number
}

export interface ReviewActivitySummary {
  from: string
  until: string
  requested: number
  progress_observed: number
  review_published: number
  rate_limit_observed: number
  failure_reported: number
  other: number
  latest: ReviewActivity[]
}
