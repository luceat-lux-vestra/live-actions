-- Scratch rollback only. A live downgrade may not discard receipts:
-- an older writer cannot uphold the durable-admission contract.
DROP INDEX idx_webhook_admission_terminal;
DROP TABLE webhook_admission_receipts;
ALTER TABLE webhook_events DROP COLUMN failure_reason;
