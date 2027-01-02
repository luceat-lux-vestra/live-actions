-- Preserve retry eligibility separately from the original delivery receipt time.
ALTER TABLE webhook_events ADD COLUMN retry_after_ms INTEGER NOT NULL DEFAULT 0;
