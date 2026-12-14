-- Defer persisted retry eligibility without altering delivery receipt or native timestamps.
ALTER TABLE webhook_events ADD COLUMN retry_after_ms INTEGER NOT NULL DEFAULT 0;
CREATE INDEX idx_webhook_events_status_received_jd ON webhook_events(status, julianday(received_at));
CREATE INDEX idx_webhook_events_status_retry_after ON webhook_events(status, retry_after_ms);
