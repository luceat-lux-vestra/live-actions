-- Durable bounded reason for failed replay, including pre-receipt legacy rows.
ALTER TABLE webhook_events ADD COLUMN failure_reason TEXT
    CHECK (failure_reason IS NULL OR failure_reason IN ('missing_payload', 'permanent_processing_failure'));

-- Compact admission records outlive successful replay payload cleanup.
CREATE TABLE webhook_admission_receipts (
    delivery_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    ordering_key TEXT NOT NULL,
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
    received_at TEXT NOT NULL,
    outcome TEXT NOT NULL DEFAULT 'pending' CHECK (outcome IN ('pending', 'processed', 'failed')),
    terminal_at TEXT,
    native_effect_committed INTEGER NOT NULL DEFAULT 0 CHECK (native_effect_committed IN (0,1)),
    failure_reason TEXT CHECK (failure_reason IS NULL OR failure_reason IN ('missing_payload', 'permanent_processing_failure')),
    CHECK (native_effect_committed = 0 OR event_type IN ('workflow_job', 'workflow_run')),
    CHECK ((outcome = 'failed' AND failure_reason IS NOT NULL) OR
           (outcome != 'failed' AND failure_reason IS NULL)),
    CHECK ((outcome = 'pending' AND terminal_at IS NULL) OR
           (outcome != 'pending' AND terminal_at IS NOT NULL))
);
CREATE INDEX idx_webhook_admission_terminal ON webhook_admission_receipts(outcome, terminal_at)
    WHERE outcome = 'processed';
