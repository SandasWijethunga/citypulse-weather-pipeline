"""
CityPulse daily transformation job.

Reads staging.weather_raw via JDBC, cleans it, maps weather codes to
categories, and (re)builds the warehouse fact tables.

Run standalone (e.g. from the Airflow BashOperator) as:
    spark-submit --jars /opt/jdbc/postgresql-42.7.4.jar transform_job.py

WRITE STRATEGY: overwrite, not upsert. Justification (see also the
report): the whole point of a daily batch job is that it can be safely
re-run - staging is the durable source of truth, and dropping+rebuilding
the warehouse tables from staging each run means there's no possibility
of the warehouse drifting from staging, no upsert-key edge cases to get
wrong, and no accumulation of update anomalies. At this data volume
(5 cities x 24 hourly readings/day) a full rebuild is cheap. The
staging table itself is append-only and never overwritten - it retains
full history regardless of how the warehouse is rebuilt.
"""
import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

PG_HOST = os.environ.get("PG_WAREHOUSE_HOST", "postgres")
PG_PORT = os.environ.get("PG_WAREHOUSE_PORT", "5432")
PG_DB = os.environ.get("PG_WAREHOUSE_DB", "citypulse")
PG_USER = os.environ.get("PG_WAREHOUSE_USER", "citypulse")
PG_PASSWORD = os.environ.get("PG_WAREHOUSE_PASSWORD", "citypulse")
JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_PROPS = {
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver",
}

# Schema of the JSON payload stored in staging.weather_raw.raw_json
RAW_JSON_SCHEMA = StructType([
    StructField("city", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("time", StringType()),
    StructField("temperature_2m", DoubleType()),
    StructField("relative_humidity_2m", DoubleType()),
    StructField("precipitation", DoubleType()),
    StructField("weather_code", IntegerType()),
    StructField("wind_speed_10m", DoubleType()),
    StructField("fetched_at", StringType()),
])


def weather_code_to_category(code_col):
    """Map WMO weather_code to the categories specified in the assignment."""
    return (
        F.when(code_col == 0, "Clear")
         .when(code_col.isin(1, 2, 3), "Partly cloudy / Overcast")
         .when(code_col.isin(45, 48), "Fog")
         .when(code_col.between(51, 67), "Drizzle / Rain")
         .when(code_col.between(71, 77), "Snow")
         .when(code_col.between(80, 82), "Rain showers")
         .when(code_col.between(95, 99), "Thunderstorm")
         .otherwise("Unknown")
    )


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("citypulse-transform")
        .config("spark.driver.extraClassPath", "/opt/jdbc/postgresql-42.7.4.jar")
        .config("spark.executor.extraClassPath", "/opt/jdbc/postgresql-42.7.4.jar")
        .getOrCreate()
    )


def read_staging(spark: SparkSession):
    return spark.read.jdbc(
        url=JDBC_URL,
        table="staging.weather_raw",
        properties=JDBC_PROPS,
    )


def clean_and_build_hourly(staging_df):
    """
    staging.weather_raw -> cleaned fact_weather_hourly-shaped DataFrame.

    Steps: parse the JSONB payload (arrives as a string via JDBC), cast
    types, drop rows missing required fields, de-duplicate on
    (city, reading_time) keeping the most recently ingested row, map
    weather_code to its category.
    """
    parsed = staging_df.withColumn(
        "payload", F.from_json(F.col("raw_json").cast("string"), RAW_JSON_SCHEMA)
    )

    flat = parsed.select(
        F.col("payload.city").alias("city_name"),
        F.to_timestamp("payload.time").alias("reading_time"),
        F.col("payload.temperature_2m").alias("temperature_c"),
        F.col("payload.relative_humidity_2m").alias("humidity_pct"),
        F.col("payload.precipitation").alias("precipitation_mm"),
        F.col("payload.wind_speed_10m").alias("wind_speed_kmh"),
        F.col("payload.weather_code").alias("weather_code"),
        F.col("ingested_at"),
    )

    # Required fields for a usable reading: city, reading_time, temperature.
    # Rows missing these are dropped as unusable; other missing metrics
    # (e.g. a null precipitation reading) are kept as NULL rather than
    # invented, since a fabricated 0 would silently bias the aggregates.
    cleaned = flat.filter(
        F.col("city_name").isNotNull()
        & F.col("reading_time").isNotNull()
        & F.col("temperature_c").isNotNull()
    )

    # De-duplicate: same city + reading_time can appear more than once if
    # the ingestion DAG's retry logic re-fetched a reading. Keep the row
    # with the latest ingested_at.
    window = __import__("pyspark.sql.window", fromlist=["Window"]).Window.partitionBy(
        "city_name", "reading_time"
    ).orderBy(F.col("ingested_at").desc())

    deduped = (
        cleaned.withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn", "ingested_at")
    )

    return deduped.withColumn("weather_category", weather_code_to_category(F.col("weather_code"))).drop(
        "weather_code"
    )


def build_daily_aggregate(hourly_df):
    """fact_weather_hourly -> one row per city per day, per the assignment spec."""
    with_date = hourly_df.withColumn("reading_date", F.to_date("reading_time"))

    # Dominant weather category per city per day = most frequent category that day.
    category_counts = (
        with_date.groupBy("city_name", "reading_date", "weather_category")
        .agg(F.count("*").alias("cnt"))
    )
    dominant_window = __import__("pyspark.sql.window", fromlist=["Window"]).Window.partitionBy(
        "city_name", "reading_date"
    ).orderBy(F.col("cnt").desc())
    dominant = (
        category_counts.withColumn("rn", F.row_number().over(dominant_window))
        .filter(F.col("rn") == 1)
        .select("city_name", "reading_date", F.col("weather_category").alias("dominant_weather_category"))
    )

    daily = with_date.groupBy("city_name", "reading_date").agg(
        F.min("temperature_c").alias("min_temperature_c"),
        F.max("temperature_c").alias("max_temperature_c"),
        F.avg("temperature_c").alias("avg_temperature_c"),
        F.sum("precipitation_mm").alias("total_precipitation_mm"),
        F.avg("wind_speed_kmh").alias("avg_wind_speed_kmh"),
    )

    return daily.join(dominant, on=["city_name", "reading_date"], how="left")


def resolve_city_ids(spark: SparkSession, df, city_col="city_name"):
    """Join against warehouse.dim_city to attach city_id, then drop the name column."""
    dim_city = spark.read.jdbc(url=JDBC_URL, table="warehouse.dim_city", properties=JDBC_PROPS)
    joined = df.join(dim_city.select("city_id", "city_name"), df[city_col] == dim_city["city_name"], "inner")
    return joined.drop(city_col, "city_name")


def write_table(df, table_name: str):
    (
        df.write.jdbc(
            url=JDBC_URL,
            table=table_name,
            mode="overwrite",
            properties={**JDBC_PROPS, "truncate": "true"},  # TRUNCATE, not DROP - preserves column types/PK
        )
    )


def main():
    spark = build_spark_session()
    try:
        staging_df = read_staging(spark)

        hourly = clean_and_build_hourly(staging_df)
        hourly_with_ids = resolve_city_ids(spark, hourly)
        write_table(hourly_with_ids, "warehouse.fact_weather_hourly")

        daily = build_daily_aggregate(hourly)
        daily_with_ids = resolve_city_ids(spark, daily)
        write_table(daily_with_ids, "warehouse.fact_weather_daily")

        print(f"fact_weather_hourly rows written: {hourly_with_ids.count()}")
        print(f"fact_weather_daily rows written: {daily_with_ids.count()}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
