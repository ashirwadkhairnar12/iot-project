"""
AWS Lambda — Kinesis → TimescaleDB ingestion handler

Environment variables (set in Lambda configuration):
    DB_HOST         TimescaleDB host (EC2 public IP or private IP)
    DB_PORT         default 5432
    DB_NAME         default iot_data
    DB_USER         default iot_user
    DB_PASSWORD     (use Lambda env var or Secrets Manager)
"""

import os
import json
import base64
import logging
import psycopg2
from psycopg2.extras import execute_values
from datetime import datetime

log = logging.getLogger()
log.setLevel(logging.INFO)

# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------

_conn = None   # reuse across warm invocations


def get_connection():
    global _conn
    if _conn is None or _conn.closed:
        _conn = psycopg2.connect(
            host=os.environ["DB_HOST"],
            port=int(os.environ.get("DB_PORT", 5432)),
            dbname=os.environ.get("DB_NAME", "iot_data"),
            user=os.environ.get("DB_USER", "iot_user"),
            password=os.environ["DB_PASSWORD"],
            connect_timeout=5,
            sslmode="prefer",
        )
        _conn.autocommit = False
        log.info("New DB connection established.")
    return _conn


CREATE_TABLE_SQL = """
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
    status           TEXT
);

SELECT create_hypertable('sensor_readings', 'time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_device_time ON sensor_readings (device_id, time DESC);
"""


def ensure_schema(conn):
    with conn.cursor() as cur:
        for stmt in CREATE_TABLE_SQL.strip().split(";"):
            stmt = stmt.strip()
            if stmt:
                cur.execute(stmt)
    conn.commit()


INSERT_SQL = """
INSERT INTO sensor_readings
    (time, device_id, device_type, temperature_c, humidity_pct,
     pressure_hpa, vibration_ms2, power_watts, battery_pct,
     latitude, longitude, firmware_version, status)
VALUES %s
ON CONFLICT DO NOTHING
"""


def insert_rows(conn, rows):
    with conn.cursor() as cur:
        execute_values(cur, INSERT_SQL, rows, page_size=500)
    conn.commit()


# ---------------------------------------------------------------------------
# Lambda handler
# ---------------------------------------------------------------------------

def lambda_handler(event, context):
    conn = get_connection()
    ensure_schema(conn)

    rows = []
    errors = 0

    for record in event.get("Records", []):
        try:
            raw = base64.b64decode(record["kinesis"]["data"]).decode("utf-8")
            data = json.loads(raw)

            ts = data.get("timestamp", datetime.utcnow().isoformat())

            rows.append((
                ts,
                data["device_id"],
                data.get("device_type"),
                data.get("temperature_c"),
                data.get("humidity_pct"),
                data.get("pressure_hpa"),
                data.get("vibration_ms2"),
                data.get("power_watts"),
                data.get("battery_pct"),
                data.get("latitude"),
                data.get("longitude"),
                data.get("firmware_version"),
                data.get("status", "OK"),
            ))

        except Exception as exc:
            log.error("Failed to parse record: %s — %s", record.get("kinesis", {}).get("sequenceNumber"), exc)
            errors += 1

    if rows:
        try:
            insert_rows(conn, rows)
            log.info("Inserted %d rows (%d errors).", len(rows), errors)
        except Exception as exc:
            log.error("DB insert failed: %s", exc)
            conn.rollback()
            raise

    return {"statusCode": 200, "body": f"Inserted {len(rows)}, errors {errors}"}
