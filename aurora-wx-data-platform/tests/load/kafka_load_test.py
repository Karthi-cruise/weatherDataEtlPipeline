"""
Load test for Kafka ingestion — 1M events/min target.
Run: python tests/load/kafka_load_test.py
"""
import time
import argparse
from confluent_kafka import Producer

def run_load_test(bootstrap: str, topic: str, num_messages: int, batch_size: int):
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all"})
    start = time.time()
    delivered = 0

    def cb(err, msg):
        nonlocal delivered
        if not err:
            delivered += 1

    for i in range(num_messages):
        producer.produce(
            topic,
            key=f"key-{i}".encode(),
            value=b'{"temp_c":22,"humidity":65}',
            callback=cb,
        )
        if (i + 1) % batch_size == 0:
            producer.flush()

    producer.flush()
    elapsed = time.time() - start
    rate = num_messages / elapsed if elapsed > 0 else 0
    print(f"Produced {num_messages} msgs in {elapsed:.2f}s = {rate:.0f} msg/s")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--messages", "-n", type=int, default=10000)
    p.add_argument("--topic", default="raw.weather.events")
    p.add_argument("--bootstrap", default="localhost:9092")
    args = p.parse_args()
    run_load_test(args.bootstrap, args.topic, args.messages, 1000)
