"""
ingest_weather DAG
-------------------
Runs hourly. Two tasks, strictly sequential:
  1. produce_to_kafka  - fetch all 5 cities from Open-Meteo, publish to Kafka
  2. consume_from_kafka - drain the topic and load new messages into staging

Kept as two tasks (not one) so that a transient Kafka issue during
production doesn't also block/duplicate the staging load, and so each
step's logs and retries are visible independently in the Airflow UI.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from common.db import get_connection, insert_staging_row
from common.kafka_io import load_pending_messages_to_staging, produce_weather_readings
from common.weather_api import get_weather_all_cities

default_args = {
    "owner": "citypulse",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _produce_to_kafka(**context):
    readings = get_weather_all_cities()
    sent = produce_weather_readings(readings)
    context["ti"].xcom_push(key="messages_sent", value=sent)


def _consume_from_kafka(**context):
    conn = get_connection()
    try:
        loaded = load_pending_messages_to_staging(lambda msg: insert_staging_row(conn, msg))
    finally:
        conn.close()
    context["ti"].xcom_push(key="messages_loaded", value=loaded)


with DAG(
    dag_id="ingest_weather",
    description="Fetch weather for 5 cities, publish to Kafka, load into staging",
    default_args=default_args,
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["citypulse", "ingestion"],
) as dag:

    produce_to_kafka = PythonOperator(
        task_id="produce_to_kafka",
        python_callable=_produce_to_kafka,
    )

    consume_from_kafka = PythonOperator(
        task_id="consume_from_kafka",
        python_callable=_consume_from_kafka,
    )

    produce_to_kafka >> consume_from_kafka
