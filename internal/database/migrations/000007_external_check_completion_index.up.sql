-- Bound completion-history candidate selection by native completion time.
CREATE INDEX idx_check_run_observations_completion_time
    ON check_run_observations (event_time, repository_id, check_run_id)
    WHERE json_extract(snapshot, '$.check_run.status') = 'completed';
