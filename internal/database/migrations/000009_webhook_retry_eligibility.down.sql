DROP INDEX IF EXISTS idx_webhook_events_status_retry_after;
DROP INDEX IF EXISTS idx_webhook_events_status_received_jd;
ALTER TABLE webhook_events DROP COLUMN retry_after_ms;
