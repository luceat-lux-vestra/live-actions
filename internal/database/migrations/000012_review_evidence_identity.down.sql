DROP INDEX IF EXISTS idx_review_activity_submitted_identity;
ALTER TABLE review_activity DROP COLUMN classification_version;
-- Deduplication is irreversible. Restore the pre-upgrade backup for rollback.
