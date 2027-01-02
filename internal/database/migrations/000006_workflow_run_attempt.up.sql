-- Legacy rows have no authoritative attempt metadata; do not assume attempt 1.
ALTER TABLE workflow_runs ADD COLUMN run_attempt INTEGER NOT NULL DEFAULT 0 CHECK (run_attempt >= 0);
-- Match the normalized age predicate used by pending-event polling.
CREATE INDEX IF NOT EXISTS idx_webhook_events_status_received_jd
    ON webhook_events (status, julianday(received_at));
