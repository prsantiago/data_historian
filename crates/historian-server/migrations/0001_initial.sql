CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS tags (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    asset_path TEXT NOT NULL UNIQUE,
    engineering_unit TEXT NOT NULL,
    data_type TEXT NOT NULL,
    interpolation_mode TEXT NOT NULL,
    deadband DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    heartbeat_interval_ms BIGINT NOT NULL DEFAULT 0,
    source_address TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS samples (
    tag_id TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    value_type TEXT NOT NULL,
    value_float DOUBLE PRECISION,
    value_int BIGINT,
    value_bool BOOLEAN,
    value_string TEXT,
    quality_code TEXT NOT NULL,
    raw_status_code BIGINT,
    PRIMARY KEY (tag_id, timestamp)
);

SELECT create_hypertable('samples', 'timestamp', if_not_exists => TRUE);
