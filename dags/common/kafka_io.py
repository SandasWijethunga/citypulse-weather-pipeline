"""
Kafka producer/consumer helpers for CityPulse ingestion.

Design notes (worth understanding for the demo):
- Producer sends one JSON message per city, keyed by city name so all
  readings for a given city land on the same partition (keeps ordering
  per city even if we later add partitions).
- Consumer uses manual offset commits: it only commits after the batch
  has been successfully written to staging. Combined with the UNIQUE
  (city, reading_time) constraint in Postgres, this makes the load
  idempotent - if the consumer crashes and re-reads a message, the
  duplicate INSERT is a no-op (ON CONFLICT DO NOTHING).
"""
import json
import logging
import os

from kafka import KafkaConsumer, KafkaProducer

logger = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "weather_raw")
CONSUMER_GROUP = "staging_loader"


def get_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=5,
    )


def produce_weather_readings(readings: list[dict]) -> int:
    """Publish one message per reading to the weather_raw topic. Returns count sent."""
    producer = get_producer()
    try:
        for reading in readings:
            producer.send(TOPIC, key=reading["city"], value=reading)
            logger.info("Produced reading for %s at %s", reading["city"], reading["time"])
        producer.flush(timeout=30)
    finally:
        producer.close()
    return len(readings)


def get_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        # Stop polling once no new messages arrive for this long, rather
        # than blocking forever - each DAG run should be a bounded batch job.
        consumer_timeout_ms=15000,
    )


def load_pending_messages_to_staging(write_fn) -> int:
    """
    Drain all currently-available messages from weather_raw and hand each
    one to `write_fn(message: dict)`, which is expected to INSERT it into
    staging with ON CONFLICT DO NOTHING (see common/db.py).

    Offsets are committed only *after* every message in the batch has been
    written to Postgres. If the task crashes mid-batch, nothing is
    committed, so the next run re-reads the same messages - and the
    UNIQUE (city, reading_time) constraint means re-inserting them is a
    harmless no-op. That combination (commit-after-write + DB uniqueness)
    is what makes this consumer idempotent.
    """
    consumer = get_consumer()
    count = 0
    try:
        for record in consumer:
            write_fn(record.value)
            count += 1
        consumer.commit()
    finally:
        consumer.close()
    return count
