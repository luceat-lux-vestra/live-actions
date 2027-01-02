-- Restore the prior representation (including its ordering limitation).
UPDATE check_run_observations SET event_time = substr(event_time, 2)
WHERE event_time >= '~10000-' AND event_time < '~10000.';
UPDATE commit_status_observations SET created_at = substr(created_at, 2)
WHERE created_at >= '~10000-' AND created_at < '~10000.';
