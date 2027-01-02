-- Bound deferred workflow lookups to the same key and event type.
CREATE INDEX idx_webhook_events_pending_key_retry
ON webhook_events(ordering_key, event_type, retry_after_ms, github_timestamp, status_priority, delivery_id)
WHERE status = 'pending';
