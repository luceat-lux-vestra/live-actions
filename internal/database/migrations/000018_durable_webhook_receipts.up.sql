-- Durable bounded reason for failed replay, including pre-receipt legacy rows.
ALTER TABLE webhook_events ADD COLUMN failure_reason TEXT
    CHECK (failure_reason IS NULL OR failure_reason IN ('missing_payload', 'permanent_processing_failure'));

-- NULL disposition means legacy/unmanaged evidence or non-failed rows.
ALTER TABLE webhook_events ADD COLUMN failed_payload_disposition TEXT
    CHECK (failed_payload_disposition IS NULL OR (
        status = 'failed' AND (
            (failed_payload_disposition = 'retained' AND raw_payload IS NOT NULL AND length(CAST(raw_payload AS BLOB)) > 0)
            OR (failed_payload_disposition IN ('compact_budget', 'compact_missing', 'expired') AND raw_payload IS NULL)
        )));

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
    failed_payload_disposition TEXT CHECK (failed_payload_disposition IS NULL OR failed_payload_disposition IN ('retained', 'compact_budget', 'compact_missing', 'expired')),
    CHECK ((outcome = 'failed' AND failed_payload_disposition IS NOT NULL) OR
           (outcome != 'failed' AND failed_payload_disposition IS NULL)),
    CHECK (native_effect_committed = 0 OR event_type IN ('workflow_job', 'workflow_run')),
    CHECK ((outcome = 'failed' AND failure_reason IS NOT NULL) OR
           (outcome != 'failed' AND failure_reason IS NULL)),
    CHECK ((outcome = 'pending' AND terminal_at IS NULL) OR
           (outcome != 'pending' AND terminal_at IS NOT NULL))
);
CREATE INDEX idx_webhook_admission_terminal ON webhook_admission_receipts(outcome, terminal_at)
    WHERE outcome = 'processed';

CREATE INDEX idx_webhook_admission_failed_retention ON webhook_admission_receipts(terminal_at, delivery_id)
    WHERE outcome = 'failed' AND failed_payload_disposition = 'retained';

-- A one-row accounting projection. Backfill legacy rows once, then keep
-- counters in the same SQLite transactions as every ordinary queue mutation.
CREATE TABLE webhook_admission_usage (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    pending_rows INTEGER NOT NULL CHECK (pending_rows >= 0),
    pending_payload_bytes INTEGER NOT NULL CHECK (pending_payload_bytes >= 0),
    failed_rows INTEGER NOT NULL CHECK (failed_rows >= 0),
    failed_payload_bytes INTEGER NOT NULL CHECK (failed_payload_bytes >= 0),
    managed_failed_payload_bytes INTEGER NOT NULL CHECK (managed_failed_payload_bytes >= 0 AND managed_failed_payload_bytes <= failed_payload_bytes)
);
INSERT INTO webhook_admission_usage
SELECT 1,
       COALESCE(SUM(status = 'pending'), 0),
       COALESCE(SUM(CASE WHEN status = 'pending' THEN length(CAST(raw_payload AS BLOB)) ELSE 0 END), 0),
       COALESCE(SUM(status = 'failed'), 0),
       COALESCE(SUM(CASE WHEN status = 'failed' THEN length(CAST(raw_payload AS BLOB)) ELSE 0 END), 0),
       0
FROM webhook_events WHERE status IN ('pending', 'failed');


-- Bounded metadata-only terminal failure breakdown. All existing failed
-- rows are grandfathered legacy evidence; no legacy body is changed.
CREATE TABLE webhook_failure_usage (
    reason TEXT NOT NULL CHECK (reason IN ('legacy_unknown', 'missing_payload', 'permanent_processing_failure')),
    disposition TEXT NOT NULL CHECK (disposition IN ('legacy_untouched', 'retained', 'compact_budget', 'compact_missing', 'expired')),
    row_count INTEGER NOT NULL CHECK (row_count >= 0),
    PRIMARY KEY (reason, disposition)
);
WITH reasons(reason) AS (VALUES ('legacy_unknown'), ('missing_payload'), ('permanent_processing_failure')),
     dispositions(disposition) AS (VALUES ('legacy_untouched'), ('retained'), ('compact_budget'), ('compact_missing'), ('expired'))
INSERT INTO webhook_failure_usage
SELECT reason, disposition,
       CASE WHEN reason='legacy_unknown' AND disposition='legacy_untouched'
            THEN (SELECT failed_rows FROM webhook_admission_usage WHERE id=1) ELSE 0 END
FROM reasons CROSS JOIN dispositions;

CREATE TRIGGER webhook_admission_usage_insert AFTER INSERT ON webhook_events
WHEN NEW.status IN ('pending', 'failed')
BEGIN
    SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM webhook_admission_usage WHERE id = 1)
        THEN RAISE(ABORT, 'durable admission usage missing') END;
    SELECT CASE WHEN NEW.status = 'failed' AND NOT EXISTS (
        SELECT 1 FROM webhook_failure_usage
        WHERE reason=COALESCE(NEW.failure_reason,'legacy_unknown')
          AND disposition=COALESCE(NEW.failed_payload_disposition,'legacy_untouched'))
        THEN RAISE(ABORT, 'durable failure usage missing') END;
    UPDATE webhook_admission_usage SET
        pending_rows = pending_rows + (NEW.status = 'pending'),
        pending_payload_bytes = pending_payload_bytes + CASE WHEN NEW.status = 'pending' THEN COALESCE(length(CAST(NEW.raw_payload AS BLOB)), 0) ELSE 0 END,
        failed_rows = failed_rows + (NEW.status = 'failed'),
        failed_payload_bytes = failed_payload_bytes + CASE WHEN NEW.status = 'failed' THEN COALESCE(length(CAST(NEW.raw_payload AS BLOB)), 0) ELSE 0 END,
        managed_failed_payload_bytes = managed_failed_payload_bytes + CASE WHEN NEW.status = 'failed' AND NEW.failed_payload_disposition = 'retained' THEN COALESCE(length(CAST(NEW.raw_payload AS BLOB)), 0) ELSE 0 END
    WHERE id=1;
    UPDATE webhook_failure_usage SET row_count=row_count + 1
    WHERE NEW.status='failed'
      AND reason=COALESCE(NEW.failure_reason,'legacy_unknown')
      AND disposition=COALESCE(NEW.failed_payload_disposition,'legacy_untouched');
END;

CREATE TRIGGER webhook_admission_usage_delete AFTER DELETE ON webhook_events
WHEN OLD.status IN ('pending', 'failed')
BEGIN
    SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM webhook_admission_usage WHERE id = 1)
        THEN RAISE(ABORT, 'durable admission usage missing') END;
    SELECT CASE WHEN OLD.status = 'failed' AND NOT EXISTS (
        SELECT 1 FROM webhook_failure_usage
        WHERE reason=COALESCE(OLD.failure_reason,'legacy_unknown')
          AND disposition=COALESCE(OLD.failed_payload_disposition,'legacy_untouched'))
        THEN RAISE(ABORT, 'durable failure usage missing') END;
    UPDATE webhook_admission_usage SET
        pending_rows = pending_rows - (OLD.status = 'pending'),
        pending_payload_bytes = pending_payload_bytes - CASE WHEN OLD.status = 'pending' THEN COALESCE(length(CAST(OLD.raw_payload AS BLOB)), 0) ELSE 0 END,
        failed_rows = failed_rows - (OLD.status = 'failed'),
        failed_payload_bytes = failed_payload_bytes - CASE WHEN OLD.status = 'failed' THEN COALESCE(length(CAST(OLD.raw_payload AS BLOB)), 0) ELSE 0 END,
        managed_failed_payload_bytes = managed_failed_payload_bytes - CASE WHEN OLD.status = 'failed' AND OLD.failed_payload_disposition = 'retained' THEN COALESCE(length(CAST(OLD.raw_payload AS BLOB)), 0) ELSE 0 END
    WHERE id=1;
    UPDATE webhook_failure_usage SET row_count=row_count - 1
    WHERE OLD.status='failed'
      AND reason=COALESCE(OLD.failure_reason,'legacy_unknown')
      AND disposition=COALESCE(OLD.failed_payload_disposition,'legacy_untouched');
END;

CREATE TRIGGER webhook_admission_usage_update AFTER UPDATE OF status, raw_payload, failure_reason, failed_payload_disposition ON webhook_events
WHEN OLD.status IN ('pending', 'failed') OR NEW.status IN ('pending', 'failed')
BEGIN
    SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM webhook_admission_usage WHERE id = 1)
        THEN RAISE(ABORT, 'durable admission usage missing') END;
    SELECT CASE WHEN OLD.status = 'failed' AND NOT EXISTS (
        SELECT 1 FROM webhook_failure_usage
        WHERE reason=COALESCE(OLD.failure_reason,'legacy_unknown')
          AND disposition=COALESCE(OLD.failed_payload_disposition,'legacy_untouched'))
        THEN RAISE(ABORT, 'durable failure usage missing') END;
    SELECT CASE WHEN NEW.status = 'failed' AND NOT EXISTS (
        SELECT 1 FROM webhook_failure_usage
        WHERE reason=COALESCE(NEW.failure_reason,'legacy_unknown')
          AND disposition=COALESCE(NEW.failed_payload_disposition,'legacy_untouched'))
        THEN RAISE(ABORT, 'durable failure usage missing') END;
    UPDATE webhook_admission_usage SET
        pending_rows = pending_rows + (NEW.status = 'pending') - (OLD.status = 'pending'),
        pending_payload_bytes = pending_payload_bytes + CASE WHEN NEW.status = 'pending' THEN COALESCE(length(CAST(NEW.raw_payload AS BLOB)), 0) ELSE 0 END - CASE WHEN OLD.status = 'pending' THEN COALESCE(length(CAST(OLD.raw_payload AS BLOB)), 0) ELSE 0 END,
        failed_rows = failed_rows + (NEW.status = 'failed') - (OLD.status = 'failed'),
        failed_payload_bytes = failed_payload_bytes + CASE WHEN NEW.status = 'failed' THEN COALESCE(length(CAST(NEW.raw_payload AS BLOB)), 0) ELSE 0 END - CASE WHEN OLD.status = 'failed' THEN COALESCE(length(CAST(OLD.raw_payload AS BLOB)), 0) ELSE 0 END,
        managed_failed_payload_bytes = managed_failed_payload_bytes + CASE WHEN NEW.status = 'failed' AND NEW.failed_payload_disposition = 'retained' THEN COALESCE(length(CAST(NEW.raw_payload AS BLOB)), 0) ELSE 0 END - CASE WHEN OLD.status = 'failed' AND OLD.failed_payload_disposition = 'retained' THEN COALESCE(length(CAST(OLD.raw_payload AS BLOB)), 0) ELSE 0 END
    WHERE id=1;
    UPDATE webhook_failure_usage SET row_count=row_count - 1
    WHERE OLD.status='failed'
      AND reason=COALESCE(OLD.failure_reason,'legacy_unknown')
      AND disposition=COALESCE(OLD.failed_payload_disposition,'legacy_untouched');
    UPDATE webhook_failure_usage SET row_count=row_count + 1
    WHERE NEW.status='failed'
      AND reason=COALESCE(NEW.failure_reason,'legacy_unknown')
      AND disposition=COALESCE(NEW.failed_payload_disposition,'legacy_untouched');
END;
