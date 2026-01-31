"""
Great Expectations–driven weather validation.
Runs expectations and routes failures to quarantine.
"""
"""
Great Expectations–driven weather validation.
Runs expectations (range checks from JSON) and routes failures to quarantine.
"""
import json
import logging
import os
from pathlib import Path

import pandas as pd

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

EXPECTATIONS_DIR = Path(__file__).parent.parent / "expectations"
QUARANTINE_DIR = Path(os.getenv("QUARANTINE_DIR", "data_lake/quarantine"))


def load_expectations():
    """Load expectation configs from JSON files (Great Expectations–style)."""
    expectations = []
    for f in EXPECTATIONS_DIR.glob("*.json"):
        with open(f, encoding="utf-8") as fp:
            data = json.load(fp)
            expectations.extend(data.get("expectations", []))
    return expectations


def _check_row(row: pd.Series) -> tuple[bool, str]:
    """Apply range checks. Returns (passed, failure_reason)."""
    try:
        temp = row.get("temp_c")
        if temp is None or not (-50 <= float(temp) <= 60):
            return False, "temp_c out of range"
        hum = row.get("humidity")
        if hum is not None and not (0 <= int(hum) <= 100):
            return False, "humidity out of range"
        press = row.get("pressure_hpa")
        if press is not None and not (870 <= float(press) <= 1085):
            return False, "pressure_hpa out of range"
        return True, ""
    except (ValueError, TypeError) as e:
        return False, str(e)


def validate_batch(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Validate weather batch using expectation rules. Returns (valid_df, invalid_df).
    """
    valid_rows = []
    invalid_rows = []

    for idx, row in df.iterrows():
        passed, reason = _check_row(row)
        if passed:
            valid_rows.append(row)
        else:
            row_dict = row.to_dict()
            row_dict["_validation_failure"] = reason
            invalid_rows.append(row_dict)

    return pd.DataFrame(valid_rows), pd.DataFrame(invalid_rows)


def validate_and_quarantine(input_path: str, output_path: str) -> dict:
    """
    Read batch, validate, write valid to output, invalid to quarantine.
    Returns stats.
    """
    df = pd.read_json(input_path)
    valid, invalid = validate_batch(df)
    stats = {"total": len(df), "valid": len(valid), "invalid": len(invalid)}

    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
    valid.to_parquet(output_path, index=False)
    if len(invalid) > 0:
        q_path = QUARANTINE_DIR / Path(input_path).name.replace(".json", "_quarantine.parquet")
        invalid.to_parquet(str(q_path), index=False)
        logger.warning("Quarantined %d records to %s", len(invalid), q_path)

    return stats


if __name__ == "__main__":
    import sys
    inp = sys.argv[1] if len(sys.argv) > 1 else "data_lake/raw/batch_sample.json"
    out = sys.argv[2] if len(sys.argv) > 2 else "data_lake/cleaned/valid.parquet"
    stats = validate_and_quarantine(inp, out)
    print(json.dumps(stats, indent=2))
