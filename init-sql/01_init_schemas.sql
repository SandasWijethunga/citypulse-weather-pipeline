-- =========================================================
-- CityPulse schema bootstrap.
-- Runs automatically once, on first Postgres container startup
-- (mounted into /docker-entrypoint-initdb.d).
-- =========================================================

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;

-- -------------------------------------------------------
-- STAGING: raw data, exactly as received from Kafka.
-- We keep the full JSON payload untouched, plus bookkeeping
-- columns. A uniqueness constraint on (city, reading_time)
-- is what makes the Kafka -> staging load idempotent: if the
-- consumer re-reads a message (e.g. after a restart before
-- committing offsets), ON CONFLICT DO NOTHING silently skips it
-- instead of creating a duplicate row.
-- -------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.weather_raw (
    id              BIGSERIAL PRIMARY KEY,
    city            TEXT        NOT NULL,
    reading_time    TIMESTAMPTZ NOT NULL,       -- extracted from payload for the uniqueness check
    raw_json        JSONB       NOT NULL,        -- the untouched "current" object + metadata
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_staging_city_reading UNIQUE (city, reading_time)
);

CREATE INDEX IF NOT EXISTS idx_staging_weather_raw_city ON staging.weather_raw (city);
CREATE INDEX IF NOT EXISTS idx_staging_weather_raw_reading_time ON staging.weather_raw (reading_time);

-- -------------------------------------------------------
-- WAREHOUSE: clean, analytics-ready tables.
-- Populated / refreshed by the daily PySpark job.
-- -------------------------------------------------------
CREATE TABLE IF NOT EXISTS warehouse.dim_city (
    city_id     SERIAL PRIMARY KEY,
    city_name   TEXT UNIQUE NOT NULL,
    latitude    DOUBLE PRECISION NOT NULL,
    longitude   DOUBLE PRECISION NOT NULL
);

-- Seed the five fixed cities so foreign keys always resolve,
-- even before the Spark job has run once.
INSERT INTO warehouse.dim_city (city_name, latitude, longitude) VALUES
    ('Colombo',  6.9271,  79.8612),
    ('London',   51.5072, -0.1276),
    ('New York', 40.7128, -74.0060),
    ('Tokyo',    35.6895, 139.6917),
    ('Sydney',  -33.8688, 151.2093)
ON CONFLICT (city_name) DO NOTHING;

CREATE TABLE IF NOT EXISTS warehouse.fact_weather_hourly (
    city_id             INTEGER     NOT NULL REFERENCES warehouse.dim_city(city_id),
    reading_time        TIMESTAMPTZ NOT NULL,
    temperature_c       DOUBLE PRECISION,
    humidity_pct        DOUBLE PRECISION,
    precipitation_mm    DOUBLE PRECISION,
    wind_speed_kmh      DOUBLE PRECISION,
    weather_category    TEXT,
    PRIMARY KEY (city_id, reading_time)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_weather_daily (
    city_id                 INTEGER NOT NULL REFERENCES warehouse.dim_city(city_id),
    reading_date            DATE    NOT NULL,
    min_temperature_c       DOUBLE PRECISION,
    max_temperature_c       DOUBLE PRECISION,
    avg_temperature_c       DOUBLE PRECISION,
    total_precipitation_mm  DOUBLE PRECISION,
    avg_wind_speed_kmh      DOUBLE PRECISION,
    dominant_weather_category TEXT,
    PRIMARY KEY (city_id, reading_date)
);
