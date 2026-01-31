"""Unit tests for ingestion layer."""
import json
import sys
from pathlib import Path
from unittest.mock import patch, MagicMock

import pytest

# Ensure project root on path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


def test_weather_schema():
    """Validate weather Avro schema structure."""
    path = Path(__file__).resolve().parents[2] / "ingestion" / "kafka" / "schemas" / "weather.avsc"
    assert path.exists(), f"Schema not found at {path}"
    with open(path, encoding="utf-8") as f:
        schema = json.load(f)
    assert schema["type"] == "record"
    assert schema["name"] == "WeatherEvent"
    fields = {f["name"] for f in schema["fields"]}
    assert "temp_c" in fields
    assert "humidity" in fields
    assert "timestamp" in fields


def test_kinesis_put_record():
    """Test Kinesis put_record logic (mocked)."""
    with patch("ingestion.kinesis.kinesis_ingest.boto3.client") as mock_client:
        mock_kinesis = MagicMock()
        mock_client.return_value = mock_kinesis

        from ingestion.kinesis.kinesis_ingest import put_record

        result = put_record({"temp_c": 22, "source": "test"}, "key1")
        assert result is True
        mock_kinesis.put_record.assert_called_once()
