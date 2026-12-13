-- Support native occurrence range scans and representative check ordering.
CREATE INDEX idx_review_activity_occurred ON review_activity (occurred_at_ms);
CREATE INDEX idx_check_run_observations_representative
    ON check_run_observations (repository_id, check_run_id, event_time DESC,
        (json_extract(snapshot, '$.check_run.status') = 'completed') DESC, delivery_id DESC);
