"""
Bad records handler — processes quarantined records.
- Notify ops
- Attempt repair (e.g., clip outliers)
- DLQ for unrecoverable
"""
import json
import logging
import os
from pathlib import Path
from datetime import datetime

import pandas as pd

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

QUARANTINE_DIR = Path(os.getenv("QUARANTINE_DIR", "data_lake/quarantine"))
DLQ_DIR = Path(os.getenv("DLQ_DIR", "data_lake/dlq"))


def attempt_repair(row: dict) -> dict | None:
    """
    Try to repair out-of-range values by clipping.
    Returns repaired row or None if unrepairable.
    """
    repaired = row.copy()
    try:
        if "temp_c" in repaired:
            repaired["temp_c"] = max(-50, min(60, float(repaired["temp_c"])))
        if "humidity" in repaired:
            repaired["humidity"] = max(0, min(100, int(repaired["humidity"])))
        if "pressure_hpa" in repaired:
            repaired["pressure_hpa"] = max(870, min(1085, float(repaired["pressure_hpa"])))
        repaired["_repaired"] = True
        repaired["_repair_ts"] = datetime.utcnow().isoformat()
        return repaired
    except (ValueError, TypeError):
        return None


def process_quarantine_file(filepath: Path) -> dict:
    """
    Process a quarantined file: attempt repair, move unrecoverable to DLQ.
    Returns stats.
    """
    df = pd.read_parquet(filepath)
    repaired = []
    dlq = []
    for _, row in df.iterrows():
        r = row.to_dict()
        fixed = attempt_repair(r)
        if fixed:
            repaired.append(fixed)
        else:
            r["_dlq_reason"] = "unrepairable"
            dlq.append(r)

    stats = {"total": len(df), "repaired": len(repaired), "dlq": len(dlq)}
    DLQ_DIR.mkdir(parents=True, exist_ok=True)
    if repaired:
        pd.DataFrame(repaired).to_parquet(
            str(QUARANTINE_DIR / f"repaired_{filepath.name}"), index=False
        )
    if dlq:
        pd.DataFrame(dlq).to_parquet(
            str(DLQ_DIR / filepath.name), index=False
        )
    return stats


def main():
    for f in QUARANTINE_DIR.glob("*_quarantine.parquet"):
        stats = process_quarantine_file(f)
        logger.info("Processed %s: %s", f.name, stats)


if __name__ == "__main__":
    main()
