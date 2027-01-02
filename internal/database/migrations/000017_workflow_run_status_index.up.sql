-- ObserveJobCounts and unscoped status counts use a bound status predicate.
-- Cover it without scanning every retained workflow run.
CREATE INDEX idx_workflow_runs_status ON workflow_runs(status);
