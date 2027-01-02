-- Older writers could normalize a local year 9999 to UTC year 10000.
-- Prefix only those derived keys to preserve chronological ordering. The
-- original typed snapshots and normal four-digit keys remain unchanged.
UPDATE check_run_observations SET event_time = '~' || event_time
WHERE event_time >= '10000-' AND event_time < '10000.';
UPDATE commit_status_observations SET created_at = '~' || created_at
WHERE created_at >= '10000-' AND created_at < '10000.';
