-- Scratch rollback only. A live downgrade may not discard receipts:
-- an older writer cannot uphold the durable-admission contract.
DROP TRIGGER webhook_admission_usage_update;
DROP TRIGGER webhook_admission_usage_delete;
DROP TRIGGER webhook_admission_usage_insert;
DROP TABLE webhook_failure_usage;
DROP TABLE webhook_admission_usage;
DROP INDEX idx_webhook_admission_failed_retention;
DROP INDEX idx_webhook_admission_terminal;
DROP TABLE webhook_admission_receipts;
ALTER TABLE webhook_events DROP COLUMN failed_payload_disposition;
ALTER TABLE webhook_events DROP COLUMN failure_reason;
