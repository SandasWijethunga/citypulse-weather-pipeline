-- Airflow needs its own metadata database, separate from the citypulse
-- warehouse/staging schemas. Same Postgres instance, different database.
CREATE DATABASE airflow OWNER citypulse;
