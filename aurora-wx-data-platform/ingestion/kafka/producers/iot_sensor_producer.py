"""
Simulated IoT weather station → Kafka producer.
Emulates MQTT-style sensor data with variable trust scores.
"""
import json
import logging
import os
import random
import time
from typing import Any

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
SOURCE = "iot_sensor"

# Simulated sensors: (sensor_id, lat, lon, trust_score)
SENSORS = [
    ("sensor-001", 40.7128, -74.0060, 0.95),
    ("sensor-002", 51.5074, -0.1278, 0.88),
    ("sensor-003", 35.6762, 139.6503, 0.72),  # Lower trust
    ("sensor-004", 19.0760, 72.8777, 0.90),
]


def generate_sensor_reading(sensor_id: str, lat: float, lon: float, trust: float) -> dict[str, Any]:
    """Generate simulated IoT sensor reading with occasional anomalies."""
    base_temp = 20 + random.gauss(0, 5)
    # 5% chance of anomaly (drift/spike)
    if random.random() < 0.05:
        base_temp += random.choice([-30, 30, 50])
    return {
        "timestamp": int(time.time() * 1000),
        "source": SOURCE,
        "sensor_id": sensor_id,
        "lat": lat,
        "lon": lon,
        "temp_c": round(base_temp, 2),
        "humidity": random.randint(30, 95),
        "pressure_hpa": random.randint(1000, 1030),
        "wind_speed_ms": round(max(0, random.gauss(5, 3)), 2),
        "conditions": random.choice(["Clear", "Clouds", "Rain", "Fog"]),
        "trust_score": trust,
    }


def delivery_callback(err, msg):
    if err:
        logger.error("Delivery failed: %s", err)
    else:
        logger.debug("Delivered to %s [%d]", msg.topic(), msg.partition())


def main():
    schema_registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    schema_path = os.path.join(os.path.dirname(__file__), "../schemas/sensor.avsc")
    with open(schema_path, encoding="utf-8") as f:
        schema_str = f.read()

    avro_serializer = AvroSerializer(
        schema_registry, schema_str,
        lambda d, ctx: json.dumps(d) if isinstance(d, dict) else d
    )

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "iot-producer",
        "acks": "all",
        "retries": 3,
    })

    while True:
        for sensor_id, lat, lon, trust in SENSORS:
            record = generate_sensor_reading(sensor_id, lat, lon, trust)
            try:
                producer.produce(
                    topic=TOPIC,
                    key=sensor_id.encode("utf-8"),
                    value=avro_serializer(
                        record,
                        SerializationContext(TOPIC, MessageField.VALUE),
                    ),
                    callback=delivery_callback,
                )
            except Exception as e:
                logger.error("Produce failed: %s", e)
        producer.flush()
        logger.info("Produced IoT batch for %d sensors", len(SENSORS))
        time.sleep(30)  # Every 30 sec


if __name__ == "__main__":
    main()
