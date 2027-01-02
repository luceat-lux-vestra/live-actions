-- API evidence is independent from immutable webhook observations and metrics.
-- A retained source revision must exist; deleting a whole observed identity
-- expires its verification via the existing cleanup's foreign-key cascade.
CREATE TABLE external_check_verifications (
    repository_id INTEGER NOT NULL CHECK (repository_id > 0),
    check_run_id INTEGER NOT NULL CHECK (check_run_id > 0),
    observation_revision INTEGER NOT NULL REFERENCES check_run_observations(id) ON DELETE CASCADE,
    verified_at_ms INTEGER NOT NULL,
    snapshot TEXT NOT NULL,
    PRIMARY KEY (repository_id, check_run_id)
);

-- Keep foreign-key cascade checks indexed during existing identity retention.
CREATE INDEX idx_external_check_verifications_revision
    ON external_check_verifications(observation_revision);
