CREATE TABLE review_activity (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repository_id INTEGER NOT NULL,
    repository_name TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    provider TEXT NOT NULL,
    actor TEXT NOT NULL,
    kind TEXT NOT NULL,
    mode TEXT NOT NULL,
    event_type TEXT NOT NULL,
    source_id INTEGER NOT NULL,
    occurred_at_ms INTEGER NOT NULL,
    received_at_ms INTEGER NOT NULL,
    delivery_id TEXT NOT NULL UNIQUE,
    UNIQUE (repository_id, pr_number, provider, event_type, source_id, occurred_at_ms, kind, mode)
);
CREATE INDEX idx_review_activity_received ON review_activity(received_at_ms);

-- Submitted review identity is independent of mutable provider labels.
CREATE UNIQUE INDEX idx_review_activity_submitted_identity
ON review_activity(repository_id, pr_number, source_id)
WHERE event_type = 'pull_request_review';
