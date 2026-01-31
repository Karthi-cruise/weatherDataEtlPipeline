"""
OpenWeatherMap API → Kafka producer.
Fetches weather data every 1 min and publishes to raw.weather.events.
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
SOURCE = "openweathermap"
OWM_API_KEY = os.getenv("OPENWEATHER_API_KEY", "")
OWM_CITIES = ["London", "New York", "Tokyo", "Mumbai", "Sydney"]


def fetch_weather(city: str) -> dict[str, Any] | None:
    """Fetch current weather from OpenWeatherMap API."""
    if not OWM_API_KEY:
        logger.warning("OPENWEATHER_API_KEY not set, using mock data")
        return _mock_weather(city)
    url = f"https://api.openweathermap.org/data/2.5/weather?q={city}&appid={OWM_API_KEY}&units=metric"
    try:
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        return {
            "timestamp": int(time.time() * 1000),
            "source": SOURCE,
            "city": city,
            "lat": data["coord"]["lat"],
            "lon": data["coord"]["lon"],
            "temp_c": data["main"]["temp"],
            "humidity": data["main"]["humidity"],
            "pressure_hpa": data["main"]["pressure"],
            "wind_speed_ms": data["wind"]["speed"],
            "conditions": data["weather"][0]["main"],
            "trust_score": 0.95,
        }
    except Exception as e:
        logger.error("Failed to fetch %s: %s", city, e)
        return None


def _mock_weather(city: str) -> dict[str, Any]:
    """Return mock weather when API key not configured."""
    import random
    return {
        "timestamp": int(time.time() * 1000),
        "source": SOURCE,
        "city": city,
        "lat": round(random.uniform(-90, 90), 4),
        "lon": round(random.uniform(-180, 180), 4),
        "temp_c": round(random.uniform(-10, 40), 2),
        "humidity": random.randint(30, 95),
        "pressure_hpa": random.randint(1000, 1030),
        "wind_speed_ms": round(random.uniform(0, 25), 2),
        "conditions": random.choice(["Clear", "Clouds", "Rain"]),
        "trust_score": 0.95,
    }


def delivery_callback(err, msg):
    if err:
        logger.error("Delivery failed: %s", err)
    else:
        logger.debug("Delivered to %s [%d]", msg.topic(), msg.partition())


def main():
    schema_registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    with open(
        os.path.join(os.path.dirname(__file__), "../schemas/weather.avsc"), encoding="utf-8"
    ) as f:
        schema_str = f.read()

    avro_serializer = AvroSerializer(
        schema_registry, schema_str, lambda d, ctx: json.dumps(d) if isinstance(d, dict) else d
    )

    producer_config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "openweather-producer",
        "acks": "all",
        "retries": 3,
    }
    producer = Producer(producer_config)

    while True:
        for city in OWM_CITIES:
            record = fetch_weather(city)
            if record:
                try:
                    producer.produce(
                        topic=TOPIC,
                        key=city.encode("utf-8"),
                        value=avro_serializer(
                            record,
                            SerializationContext(TOPIC, MessageField.VALUE),
                        ),
                        callback=delivery_callback,
                    )
                except Exception as e:
                    logger.error("Produce failed: %s", e)
        producer.flush()
        logger.info("Produced batch for %d cities", len(OWM_CITIES))
        time.sleep(60)


if __name__ == "__main__":
    main()
