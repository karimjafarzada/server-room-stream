BEGIN;

CREATE TABLE IF NOT EXISTS pipeline_meta (
    singleton smallint PRIMARY KEY CHECK (singleton = 1),
    profile text NOT NULL
);

-- Timestamps are UTC epoch seconds, so bucketing never depends on the session timezone.
CREATE TABLE IF NOT EXISTS sensor_clock (
    sensor_id text PRIMARY KEY,
    max_seen bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS event_ledger (
    event_id text PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS sensor_windows (
    sensor_id text NOT NULL,
    window_start bigint NOT NULL,
    event_count bigint NOT NULL CHECK (event_count > 0),
    temperature_sum bigint NOT NULL,
    average_c double precision NOT NULL,
    PRIMARY KEY (sensor_id, window_start)
);

CREATE TABLE IF NOT EXISTS late_events (
    event_id text PRIMARY KEY REFERENCES event_ledger (event_id),
    sensor_id text NOT NULL,
    event_time bigint NOT NULL,
    temperature_c integer NOT NULL,
    window_start bigint NOT NULL,
    watermark bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS dead_letters (
    source_ref text PRIMARY KEY,
    message_key bytea,
    payload bytea,
    reason text NOT NULL CHECK (length(reason) > 0)
);

COMMIT;
