"""
Raw event consumer — reads from raw.weather.events and writes to S3/landing.
In production: triggers validation and downstream processing.
"""
import json
import logging
import os
from pathlib import Path

from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC = "raw.weather.events"
GROUP_ID = "raw-event-consumer"
# Local landing for dev; S3 path in prod
LANDING_DIR = Path(os.getenv("LANDING_DIR", "data_lake/raw"))


def main():
    LANDING_DIR.mkdir(parents=True, exist_ok=True)
    schema_registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    schema_path = Path(__file__).parent.parent / "schemas" / "weather.avsc"
    with open(schema_path, encoding="utf-8") as f:
        schema_str = f.read()

    avro_deserializer = AvroDeserializer(schema_registry, schema_str)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([TOPIC])

    batch = []
    batch_size = 100

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Consumer error: %s", msg.error())
                continue

            try:
                value = avro_deserializer(
                    msg.value(),
                    SerializationContext(msg.topic(), MessageField.VALUE),
                )
                if isinstance(value, bytes):
                    value = json.loads(value.decode("utf-8"))
                batch.append(value)
            except Exception as e:
                logger.warning("Deserialize failed, skipping: %s", e)
                continue

            if len(batch) >= batch_size:
                _write_batch(batch)
                batch = []

    finally:
        if batch:
            _write_batch(batch)
        consumer.close()


def _write_batch(records: list) -> None:
    """Write batch to landing zone (local file or S3 in prod)."""
    import datetime
    ts = datetime.datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    fpath = LANDING_DIR / f"batch_{ts}.json"
    with open(fpath, "w", encoding="utf-8") as f:
        json.dump(records, f, indent=2)
    logger.info("Wrote %d records to %s", len(records), fpath)


if __name__ == "__main__":
    main()
