-- Existing rows and old writers use version 0; current writes set version 1.
ALTER TABLE review_activity ADD COLUMN classification_version INTEGER NOT NULL DEFAULT 0;
-- A native submitted review ID is independent of mutable provider labels.
-- Preserve the earliest stored observation for each identity.
DELETE FROM review_activity
WHERE event_type = 'pull_request_review'
  AND id NOT IN (
    SELECT MIN(id) FROM review_activity
    WHERE event_type = 'pull_request_review'
    GROUP BY repository_id, pr_number, source_id
  );
CREATE UNIQUE INDEX idx_review_activity_submitted_identity
ON review_activity(repository_id, pr_number, source_id)
WHERE event_type = 'pull_request_review';
