"""Integration tests — require Kafka running (docker-compose up)."""
import os
import time
import pytest


@pytest.mark.integration
@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION") != "1",
    reason="Integration tests skipped unless RUN_INTEGRATION=1"
)
def test_kafka_producer_consumer():
    """Produce and consume a message (Kafka must be up)."""
    from confluent_kafka import Producer, Consumer, KafkaError

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = "test.aurora.wx"
    producer = Producer({"bootstrap.servers": bootstrap})
    producer.produce(topic, key=b"test", value=b"hello")
    producer.flush()

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": "test-consumer",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([topic])
    msg = consumer.poll(timeout=5.0)
    consumer.close()
    assert msg is not None
    assert msg.value() == b"hello"
