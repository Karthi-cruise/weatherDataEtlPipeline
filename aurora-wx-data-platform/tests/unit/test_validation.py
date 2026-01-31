"""Unit tests for data quality validation."""
import pandas as pd
import pytest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from data_quality.validators.validate_weather import validate_batch, _check_row


def test_check_row_valid():
    row = pd.Series({"temp_c": 25, "humidity": 70, "pressure_hpa": 1013})
    passed, reason = _check_row(row)
    assert passed is True
    assert reason == ""


def test_check_row_temp_out_of_range():
    row = pd.Series({"temp_c": 100, "humidity": 70, "pressure_hpa": 1013})
    passed, reason = _check_row(row)
    assert passed is False
    assert "temp" in reason.lower()


def test_validate_batch():
    df = pd.DataFrame([
        {"temp_c": 20, "humidity": 60, "pressure_hpa": 1013},
        {"temp_c": 200, "humidity": 60, "pressure_hpa": 1013},  # Invalid
    ])
    valid, invalid = validate_batch(df)
    assert len(valid) == 1
    assert len(invalid) == 1
    assert invalid.iloc[0]["_validation_failure"]
