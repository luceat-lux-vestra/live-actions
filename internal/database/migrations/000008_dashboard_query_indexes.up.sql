-- Support native occurrence range scans and normalized retention predicates.
CREATE INDEX idx_review_activity_occurred ON review_activity (occurred_at_ms);
CREATE INDEX idx_workflow_runs_created_jd ON workflow_runs (julianday(created_at));
CREATE INDEX idx_workflow_jobs_created_jd ON workflow_jobs (julianday(created_at));
-- Match the shared representative ordering within a check identity.
CREATE INDEX idx_check_run_observations_representative
    ON check_run_observations (repository_id, check_run_id, event_time DESC,
        (json_extract(snapshot, '$.check_run.status') = 'completed') DESC, delivery_id DESC);
