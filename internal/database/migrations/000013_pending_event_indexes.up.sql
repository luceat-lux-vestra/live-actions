-- Migration 6 already owns the normalized received-time index.
-- Add only the independent deferred-retry eligibility index.
CREATE INDEX idx_webhook_events_status_retry_after ON webhook_events(status, retry_after_ms);
