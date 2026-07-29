"""
transform_weather DAG
----------------------
Runs daily. Single task: spark-submit the cleaning/aggregation job that
rebuilds the warehouse fact tables from staging.

Uses BashOperator + spark-submit (local mode) rather than the Spark
provider, since this project intentionally runs a single local Spark
process - no standalone Spark cluster to submit to.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "citypulse",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

SPARK_SUBMIT_CMD = (
    "spark-submit "
    "--master local[*] "
    "--jars /opt/jdbc/postgresql-42.7.4.jar "
    "/opt/airflow/spark/transform_job.py"
)

with DAG(
    dag_id="transform_weather",
    description="Daily PySpark job: clean staging data, build warehouse fact tables",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["citypulse", "transform"],
) as dag:

    # PG_WAREHOUSE_* env vars are already set container-wide (see
    # docker-compose.yml's x-airflow-common), so the Spark job picks them
    # up automatically - no need to pass `env=` here.
    run_spark_job = BashOperator(
        task_id="run_spark_job",
        bash_command=SPARK_SUBMIT_CMD,
    )
