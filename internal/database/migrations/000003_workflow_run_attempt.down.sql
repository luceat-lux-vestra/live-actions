DROP INDEX IF EXISTS idx_workflow_jobs_created_jd;
DROP INDEX IF EXISTS idx_workflow_runs_created_jd;
ALTER TABLE workflow_runs DROP COLUMN run_attempt;
