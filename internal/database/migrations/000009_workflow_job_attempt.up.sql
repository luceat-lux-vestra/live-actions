ALTER TABLE workflow_jobs ADD COLUMN run_attempt INTEGER NOT NULL DEFAULT 0 CHECK (run_attempt >= 0);
CREATE INDEX idx_workflow_jobs_run_attempt ON workflow_jobs (run_id, run_attempt, created_at);
