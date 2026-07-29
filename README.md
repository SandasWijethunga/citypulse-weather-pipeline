# CityPulse: A Weather Analytics Pipeline

An end-to-end data engineering project: Airflow orchestrates an hourly
ingestion of live weather data for five cities through Kafka into a
Postgres staging table, and a daily PySpark job cleans and aggregates it
into a warehouse schema that SQL analytics queries run against.

## Architecture

```
                         hourly (@hourly)
  Open-Meteo API  ─────────────────────────────►  Airflow DAG: ingest_weather
  (5 fixed cities)                                 ├─ task: produce_to_kafka
                                                     └─ task: consume_from_kafka
                                                              │
                                                              ▼
                                                     Kafka topic: weather_raw
                                                              │
                                                              ▼
                                                 Postgres: staging.weather_raw
                                                     (raw JSON, append-only)
                                                              │
                                                     daily (@daily)
                                                              ▼
                                              Airflow DAG: transform_weather
                                                 └─ task: run_spark_job
                                                     (PySpark, JDBC read/write)
                                                              │
                                                              ▼
                                        Postgres: warehouse.dim_city
                                                   warehouse.fact_weather_hourly
                                                   warehouse.fact_weather_daily
                                                              │
                                                              ▼
                                                     analytics.sql queries
```

**Components**

| Component | Role |
|---|---|
| `docker-compose.yml` | Boots Postgres, single-broker Kafka (KRaft mode), and Airflow (webserver + scheduler) |
| `init-sql/` | Creates the Airflow metadata DB, and the `staging`/`warehouse` schemas + tables, on first Postgres startup |
| `dags/ingest_weather.py` | Hourly DAG: fetch all 5 cities, publish to Kafka, load into staging |
| `dags/transform_weather.py` | Daily DAG: runs the PySpark job |
| `dags/common/` | Shared code: Open-Meteo client, Kafka producer/consumer, Postgres staging writer |
| `spark/transform_job.py` | Cleans, dedupes, maps weather codes, aggregates, writes warehouse tables |
| `analytics.sql` | The five required analytical queries |

## Prerequisites

- Docker and Docker Compose
- Ports `5432`, `8080`, `9092` free on your machine

## Running from scratch

```bash
git clone <your-repo-url>
cd citypulse

# Build and start everything (first run also builds the custom Airflow image)
docker compose up -d --build

# Watch logs until postgres, kafka, and airflow-init all report healthy/done
docker compose ps
```

Once `airflow-webserver` is up:

1. Open **http://localhost:8080** and log in with `admin` / `admin`.
2. Unpause both DAGs: `ingest_weather` and `transform_weather`.
3. Trigger `ingest_weather` manually a few times (or let it run hourly) to
   accumulate staging data. **Let it run for a few days before the demo**
   so `transform_weather` has meaningful history to aggregate.
4. Trigger `transform_weather` to populate the warehouse tables.
5. Run the queries in `analytics.sql` against the `citypulse` database
   (e.g. `docker compose exec postgres psql -U citypulse -d citypulse -f /dev/stdin < analytics.sql`
   or via any SQL client on `localhost:5432`).

## Verifying each stage

- **Kafka**: `docker compose exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic weather_raw --from-beginning` to watch raw messages.
- **Staging**: `SELECT * FROM staging.weather_raw ORDER BY ingested_at DESC LIMIT 10;`
- **Warehouse**: `SELECT * FROM warehouse.fact_weather_daily ORDER BY reading_date DESC;`

## Stopping / resetting

```bash
docker compose down            # stop, keep data
docker compose down -v         # stop and wipe all volumes (fresh start)
```
