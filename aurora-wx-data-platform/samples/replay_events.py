"""
Replay sample events to Kafka for local testing.
Run: python samples/replay_events.py
"""
import json
import os
import sys
from pathlib import Path

# Add project root (parent of aurora-wx-data-platform when running from there)
root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(root))
os.chdir(root)

from confluent_kafka import Producer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "raw.weather.events"
SAMPLE_FILE = Path(__file__).parent / "sample_weather.json"


def main():
    with open(SAMPLE_FILE, encoding="utf-8") as f:
        events = json.load(f)

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    for evt in events:
        key = evt.get("sensor_id") or evt.get("city") or evt.get("station_id") or "unknown"
        producer.produce(
            TOPIC,
            key=str(key).encode("utf-8"),
            value=json.dumps(evt).encode("utf-8"),
        )
    producer.flush()
    print(f"Replayed {len(events)} events to {TOPIC}")


if __name__ == "__main__":
    main()
