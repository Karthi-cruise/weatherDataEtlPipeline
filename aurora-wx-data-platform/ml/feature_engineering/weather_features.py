"""
Weather feature engineering for ML models.
Feast-ready schema; used by storm/heatwave/rainfall predictors.
"""
import numpy as np
import pandas as pd
from typing import Optional


def compute_rolling_features(df: pd.DataFrame, window: int = 24) -> pd.DataFrame:
    """Add rolling mean/std for temp, humidity, pressure."""
    for col in ["temp_c", "humidity", "pressure_hpa"]:
        if col in df.columns:
            df[f"{col}_rolling_mean_{window}"] = df[col].rolling(window, min_periods=1).mean()
            df[f"{col}_rolling_std_{window}"] = df[col].rolling(window, min_periods=1).std()
    return df


def compute_temp_trend(df: pd.DataFrame) -> pd.DataFrame:
    """Rate of temp change (heatwave indicator)."""
    if "temp_c" in df.columns:
        df["temp_trend"] = df["temp_c"].diff()
    return df


def compute_heat_index(temp_c: float, humidity: int) -> float:
    """Simplified heat index (feels-like temp)."""
    t = temp_c * 9/5 + 32
    hi = -42.379 + 2.04901523*t + 10.14333127*humidity - 0.22475541*t*humidity
    return (hi - 32) * 5/9


def build_ml_features(df: pd.DataFrame) -> pd.DataFrame:
    """Full feature pipeline for ML models."""
    df = df.copy()
    df = compute_rolling_features(df)
    df = compute_temp_trend(df)
    if "temp_c" in df.columns and "humidity" in df.columns:
        df["heat_index"] = df.apply(
            lambda r: compute_heat_index(r["temp_c"], r.get("humidity", 50)), axis=1
        )
    return df
