-- Existing rows have unknown attempt metadata; do not assume attempt 1.
ALTER TABLE workflow_runs ADD COLUMN run_attempt INTEGER NOT NULL DEFAULT 0 CHECK (run_attempt >= 0);
CREATE INDEX idx_workflow_runs_created_jd ON workflow_runs (julianday(created_at));
CREATE INDEX idx_workflow_jobs_created_jd ON workflow_jobs (julianday(created_at));
