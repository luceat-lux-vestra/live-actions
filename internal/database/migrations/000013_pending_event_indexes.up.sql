-- Support normalized age predicates and deferred retry eligibility without scanning all pending rows.
CREATE INDEX idx_webhook_events_status_received_jd ON webhook_events(status, julianday(received_at));
CREATE INDEX idx_webhook_events_status_retry_after ON webhook_events(status, retry_after_ms);
