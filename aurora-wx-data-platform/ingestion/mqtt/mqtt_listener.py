"""
MQTT listener — bridges IoT weather station data to Kafka.
Subscribes to weather topics and forwards to raw.weather.events.
"""
import json
import logging
import os
import time
from typing import Any

import paho.mqtt.client as mqtt
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = "weather/+/sensors"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = "raw.weather.events"


def on_connect(client, userdata, flags, reason_code, properties=None):
    logger.info("MQTT connected: %s", reason_code)
    client.subscribe(MQTT_TOPIC)


def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
        kafka_producer = userdata.get("kafka_producer")
        if kafka_producer:
            record = _normalize_mqtt_to_weather(payload, msg.topic)
            kafka_producer.produce(
                topic=KAFKA_TOPIC,
                key=record.get("sensor_id", "unknown").encode("utf-8"),
                value=json.dumps(record).encode("utf-8"),
            )
            kafka_producer.poll(0)
    except Exception as e:
        logger.warning("MQTT message processing failed: %s", e)


def _normalize_mqtt_to_weather(payload: dict, topic: str) -> dict[str, Any]:
    """Normalize MQTT payload to weather event schema."""
    import datetime
    sensor_id = topic.split("/")[1] if "/" in topic else "unknown"
    return {
        "timestamp": int(time.time() * 1000),
        "source": "mqtt",
        "sensor_id": sensor_id,
        "lat": payload.get("lat", 0.0),
        "lon": payload.get("lon", 0.0),
        "temp_c": payload.get("temp", payload.get("temp_c", 20.0)),
        "humidity": payload.get("humidity", 70),
        "pressure_hpa": payload.get("pressure", payload.get("pressure_hpa", 1013)),
        "wind_speed_ms": payload.get("wind_speed", payload.get("wind_speed_ms", 0)),
        "conditions": payload.get("conditions", "Unknown"),
        "trust_score": payload.get("trust_score", 0.8),
    }


def main():
    kafka_producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "mqtt-bridge",
    })
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.user_data_set({"kafka_producer": kafka_producer})
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_BROKER, MQTT_PORT, 60)
    client.loop_forever()


if __name__ == "__main__":
    main()
