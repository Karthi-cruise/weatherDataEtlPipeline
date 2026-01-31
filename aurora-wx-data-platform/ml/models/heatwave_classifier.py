"""
Heatwave classifier — detects sustained high temp + high humidity.
Threshold: 3+ consecutive hours with temp > 35°C and humidity > 60%.
"""
import numpy as np
import pandas as pd
from typing import Optional


def is_heatwave(hours: pd.DataFrame, temp_col: str = "temp_c", humidity_col: str = "humidity",
                temp_thresh: float = 35, humidity_thresh: int = 60, min_hours: int = 3) -> bool:
    """Check if recent window qualifies as heatwave."""
    hot = (hours[temp_col] >= temp_thresh) & (hours[humidity_col] >= humidity_thresh)
    consecutive = hot.rolling(min_hours).sum()
    return (consecutive >= min_hours).any()


def predict_batch(df: pd.DataFrame, window: int = 24) -> pd.Series:
    """Classify each row based on trailing window."""
    return df.rolling(window).apply(
        lambda w: is_heatwave(pd.DataFrame(w, columns=df.columns)[:window])
        if len(w) >= window else False,
        raw=False
    ).fillna(0).astype(bool)
