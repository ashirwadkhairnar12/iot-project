-- =============================================================
-- init.sql — TimescaleDB schema for Kinetic EV IoT Pipeline
-- Run with:
--   sudo -u postgres psql -d iot_data < init.sql
-- =============================================================

-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- =============================================================
-- Main telemetry table
-- =============================================================
CREATE TABLE IF NOT EXISTS sensor_readings (
    time             TIMESTAMPTZ       NOT NULL,
    device_id        TEXT              NOT NULL,
    device_type      TEXT,
    temperature_c    DOUBLE PRECISION,
    humidity_pct     DOUBLE PRECISION,
    pressure_hpa     DOUBLE PRECISION,
    vibration_ms2    DOUBLE PRECISION,
    power_watts      DOUBLE PRECISION,
    battery_pct      DOUBLE PRECISION,
    latitude         DOUBLE PRECISION,
    longitude        DOUBLE PRECISION,
    firmware_version TEXT,
    status           TEXT              DEFAULT 'OK'
);

-- Convert to hypertable partitioned by time (1 day chunks)
SELECT create_hypertable(
    'sensor_readings',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

-- =============================================================
-- Indexes
-- =============================================================

-- Most common query pattern: device + time range
CREATE INDEX IF NOT EXISTS idx_device_time
    ON sensor_readings (device_id, time DESC);

-- Status-based filtering (alerts dashboard)
CREATE INDEX IF NOT EXISTS idx_status_time
    ON sensor_readings (status, time DESC)
    WHERE status != 'OK';

-- =============================================================
-- Continuous aggregate — 5-minute rollup
-- Pre-computes averages so dashboard chart queries are instant
-- =============================================================
CREATE MATERIALIZED VIEW IF NOT EXISTS sensor_readings_5min
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('5 minutes', time)  AS bucket,
    device_id,
    AVG(temperature_c)              AS avg_temperature_c,
    AVG(humidity_pct)               AS avg_humidity_pct,
    AVG(pressure_hpa)               AS avg_pressure_hpa,
    AVG(vibration_ms2)              AS avg_vibration_ms2,
    AVG(power_watts)                AS avg_power_watts,
    AVG(battery_pct)                AS avg_battery_pct,
    COUNT(*)                        AS reading_count
FROM sensor_readings
GROUP BY bucket, device_id
WITH NO DATA;

-- Refresh policy: keep the aggregate up to date automatically
SELECT add_continuous_aggregate_policy(
    'sensor_readings_5min',
    start_offset => INTERVAL '1 hour',
    end_offset   => INTERVAL '5 minutes',
    schedule_interval => INTERVAL '5 minutes',
    if_not_exists => TRUE
);

-- =============================================================
-- Retention policy — drop raw data older than 30 days
-- =============================================================
SELECT add_retention_policy(
    'sensor_readings',
    INTERVAL '30 days',
    if_not_exists => TRUE
);

-- =============================================================
-- Verify
-- =============================================================
SELECT
    hypertable_name,
    num_chunks
FROM timescaledb_information.hypertables
WHERE hypertable_name = 'sensor_readings';

\echo '✅  init.sql completed successfully'
