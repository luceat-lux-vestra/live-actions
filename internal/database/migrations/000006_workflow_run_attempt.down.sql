DROP INDEX IF EXISTS idx_webhook_events_status_received_jd;
ALTER TABLE workflow_runs DROP COLUMN run_attempt;
