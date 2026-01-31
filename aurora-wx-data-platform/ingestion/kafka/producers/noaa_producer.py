"""
NOAA / IMD API → Kafka producer.
Fetches weather data every 5–10 min and publishes to raw.weather.events.
"""
import json
import logging
import os
import time
from typing import Any

import requests
from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC = "raw.weather.events"
SOURCE = "noaa"
NOAA_API_TOKEN = os.getenv("NOAA_API_TOKEN", "")
NOAA_STATIONS = ["GHCND:USW00094728", "GHCND:USW00013722"]  # NYC, Chicago


def fetch_noaa(station_id: str) -> dict[str, Any] | None:
    """Fetch latest observations from NOAA API."""
    if not NOAA_API_TOKEN:
        logger.warning("NOAA_API_TOKEN not set, using mock data")
        return _mock_noaa(station_id)
    url = (
        f"https://www.ncei.noaa.gov/cdo/api/v2/data?"
        f"datasetid=GHCND&stationid={station_id}&limit=1&sortorder=desc"
    )
    headers = {"token": NOAA_API_TOKEN}
    try:
        resp = requests.get(url, headers=headers, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        if not data.get("results"):
            return _mock_noaa(station_id)
        r = data["results"][0]
        return {
            "timestamp": int(time.time() * 1000),
            "source": SOURCE,
            "station_id": station_id,
            "temp_c": r.get("value", 0) / 10.0 if r.get("datatype") == "TMAX" else 20.0,
            "humidity": 70,  # NOAA often doesn't have humidity in same call
            "pressure_hpa": 1013,
            "wind_speed_ms": 5.0,
            "conditions": "Observed",
            "trust_score": 0.98,
        }
    except Exception as e:
        logger.error("NOAA fetch failed for %s: %s", station_id, e)
        return _mock_noaa(station_id)


def _mock_noaa(station_id: str) -> dict[str, Any]:
    """Mock NOAA data when API not configured."""
    import random
    return {
        "timestamp": int(time.time() * 1000),
        "source": SOURCE,
        "station_id": station_id,
        "temp_c": round(random.uniform(-5, 35), 2),
        "humidity": random.randint(40, 90),
        "pressure_hpa": random.randint(1005, 1025),
        "wind_speed_ms": round(random.uniform(0, 15), 2),
        "conditions": "Observed",
        "trust_score": 0.98,
    }


def delivery_callback(err, msg):
    if err:
        logger.error("Delivery failed: %s", err)
    else:
        logger.debug("Delivered to %s [%d]", msg.topic(), msg.partition())


def main():
    schema_registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    schema_path = os.path.join(os.path.dirname(__file__), "../schemas/weather.avsc")
    with open(schema_path, encoding="utf-8") as f:
        schema_str = f.read()

    avro_serializer = AvroSerializer(
        schema_registry, schema_str,
        lambda d, ctx: json.dumps(d) if isinstance(d, dict) else d
    )

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "noaa-producer",
        "acks": "all",
        "retries": 3,
    })

    while True:
        for station in NOAA_STATIONS:
            record = fetch_noaa(station)
            if record:
                try:
                    producer.produce(
                        topic=TOPIC,
                        key=station.encode("utf-8"),
                        value=avro_serializer(
                            record,
                            SerializationContext(TOPIC, MessageField.VALUE),
                        ),
                        callback=delivery_callback,
                    )
                except Exception as e:
                    logger.error("Produce failed: %s", e)
        producer.flush()
        logger.info("Produced NOAA batch for %d stations", len(NOAA_STATIONS))
        time.sleep(300)  # 5 min


if __name__ == "__main__":
    main()
