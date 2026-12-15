-- Only historical/legacy writers omit the classification version.
-- Never relabel a record intentionally classified by the current writer.
-- If a rollback/redelivery produced both labels for one observation,
-- keep the earliest stored row, including its original ID and receipt.
DELETE FROM review_activity AS duplicate
WHERE duplicate.classification_version = 0
  AND duplicate.provider IN ('PR-Agent', 'Unclassified')
  AND duplicate.kind = 'requested'
  AND duplicate.event_type = 'issue_comment'
  AND duplicate.mode IN ('unspecified', 'incremental')
  AND EXISTS (
      SELECT 1 FROM review_activity AS original
      WHERE original.repository_id = duplicate.repository_id
        AND original.pr_number = duplicate.pr_number
        AND original.provider IN ('PR-Agent', 'Unclassified')
        AND original.provider <> duplicate.provider
        AND original.event_type = duplicate.event_type
        AND original.source_id = duplicate.source_id
        AND original.occurred_at_ms = duplicate.occurred_at_ms
        AND original.kind = duplicate.kind
        AND original.mode = duplicate.mode
        AND ((original.classification_version = 0 AND original.id < duplicate.id)
          OR (original.classification_version > 0 AND original.provider = 'Unclassified'
              AND duplicate.provider = 'PR-Agent'))
  );
UPDATE review_activity SET provider = 'Unclassified'
WHERE classification_version = 0 AND provider = 'PR-Agent' AND kind = 'requested'
  AND event_type = 'issue_comment' AND mode IN ('unspecified', 'incremental');
