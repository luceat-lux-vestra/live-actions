DROP INDEX IF EXISTS idx_workflow_jobs_run_attempt;
ALTER TABLE workflow_jobs DROP COLUMN run_attempt;
