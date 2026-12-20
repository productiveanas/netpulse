CREATE TABLE IF NOT EXISTS telemetry_events (
    id          TEXT PRIMARY KEY,
    batch_id    TEXT NOT NULL,
    service     TEXT NOT NULL,
    host        TEXT NOT NULL,
    metric      TEXT NOT NULL,
    value       DOUBLE PRECISION NOT NULL,
    severity    TEXT NOT NULL CHECK (severity IN ('debug', 'info', 'warn', 'error', 'critical')),
    tags_json   JSONB NOT NULL DEFAULT '{}'::jsonb,
    event_ts    TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_telemetry_events_service_ts
    ON telemetry_events (service, event_ts DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_events_severity_ts
    ON telemetry_events (severity, event_ts DESC);
