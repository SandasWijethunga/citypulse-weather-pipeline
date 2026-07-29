"""Postgres helpers for CityPulse (staging load side)."""
import os

import psycopg2
import psycopg2.extras

PG_CONFIG = {
    "host": os.environ.get("PG_WAREHOUSE_HOST", "postgres"),
    "port": os.environ.get("PG_WAREHOUSE_PORT", "5432"),
    "dbname": os.environ.get("PG_WAREHOUSE_DB", "citypulse"),
    "user": os.environ.get("PG_WAREHOUSE_USER", "citypulse"),
    "password": os.environ.get("PG_WAREHOUSE_PASSWORD", "citypulse"),
}

INSERT_STAGING_SQL = """
    INSERT INTO staging.weather_raw (city, reading_time, raw_json)
    VALUES (%s, %s, %s)
    ON CONFLICT (city, reading_time) DO NOTHING
"""


def get_connection():
    return psycopg2.connect(**PG_CONFIG)


def insert_staging_row(conn, message: dict) -> None:
    """
    Insert one Kafka message (a flat dict from get_weather()) into
    staging.weather_raw, storing the raw payload untouched as JSONB.
    """
    with conn.cursor() as cur:
        cur.execute(
            INSERT_STAGING_SQL,
            (message["city"], message["time"], psycopg2.extras.Json(message)),
        )
    conn.commit()
