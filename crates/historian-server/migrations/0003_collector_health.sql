CREATE TABLE IF NOT EXISTS collector_health (
    collector_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    samples_per_sec DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    backlog_count BIGINT NOT NULL DEFAULT 0,
    buffer_disk_bytes BIGINT NOT NULL DEFAULT 0,
    source_connected BOOLEAN NOT NULL DEFAULT FALSE,
    last_ack_at TIMESTAMPTZ,
    last_heartbeat_at TIMESTAMPTZ NOT NULL,
    evicted_samples BIGINT NOT NULL DEFAULT 0
);
