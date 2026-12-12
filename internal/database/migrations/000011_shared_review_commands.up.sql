-- The previous parser attributed both shared commands to PR-Agent.
-- Preserve evidence identity and correct only these historical requests.
UPDATE review_activity SET provider = 'Unclassified'
WHERE provider = 'PR-Agent' AND kind = 'requested'
  AND event_type = 'issue_comment' AND mode IN ('unspecified', 'incremental');
