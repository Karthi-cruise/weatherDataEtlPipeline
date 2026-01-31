"""
AWS Kinesis backup ingestion — alternative to Kafka for AWS-native deployments.
Publishes weather events to Kinesis Data Stream for Lambda/Glue consumption.
"""
import json
import logging
import os
from typing import Any

import boto3
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

STREAM_NAME = os.getenv("KINESIS_STREAM_NAME", "aurora-wx-weather-events")
REGION = os.getenv("AWS_REGION", "us-east-1")


def put_record(record: dict[str, Any], partition_key: str) -> bool:
    """Put a single record to Kinesis."""
    client = boto3.client("kinesis", region_name=REGION)
    try:
        client.put_record(
            StreamName=STREAM_NAME,
            Data=json.dumps(record).encode("utf-8"),
            PartitionKey=partition_key,
        )
        return True
    except Exception as e:
        logger.error("Kinesis put_record failed: %s", e)
        return False


def put_records_batch(records: list[dict[str, Any]], partition_key_fn=None) -> tuple[int, int]:
    """Put batch of records. Returns (success_count, failure_count)."""
    if partition_key_fn is None:
        partition_key_fn = lambda r: r.get("sensor_id") or r.get("city") or r.get("station_id") or "default"
    client = boto3.client("kinesis", region_name=REGION)
    entries = [
        {
            "Data": json.dumps(r).encode("utf-8"),
            "PartitionKey": str(partition_key_fn(r)),
        }
        for r in records
    ]
    success, fail = 0, 0
    for i in range(0, len(entries), 500):
        batch = entries[i : i + 500]
        try:
            resp = client.put_records(StreamName=STREAM_NAME, Records=batch)
            success += sum(1 for r in resp.get("Records", []) if not r.get("ErrorCode"))
            fail += sum(1 for r in resp.get("Records", []) if r.get("ErrorCode"))
        except Exception as e:
            logger.error("Kinesis put_records failed: %s", e)
            fail += len(batch)
    return success, fail


if __name__ == "__main__":
    # Test with sample record
    sample = {
        "timestamp": 1706700000000,
        "source": "kinesis_test",
        "temp_c": 22.5,
        "humidity": 65,
        "pressure_hpa": 1013,
    }
    ok = put_record(sample, "test")
    logger.info("Test put_record: %s", "OK" if ok else "FAILED")
