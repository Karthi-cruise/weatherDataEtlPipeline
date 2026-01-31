"""
ML training pipeline — orchestrates model training.
Triggered by Airflow or on-demand; supports auto-retraining on climate anomalies.
"""
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd

# Add project root
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from ml.feature_engineering.weather_features import build_ml_features
from ml.models.storm_predictor import train as train_storm
from ml.models.rainfall_forecaster import train as train_rainfall


def load_training_data(path: str) -> pd.DataFrame:
    """Load curated weather data for training."""
    return pd.read_parquet(path)


def main():
    data_path = os.getenv("TRAINING_DATA_PATH", "data_lake/curated/daily")
    if not Path(data_path).exists():
        print("No training data found, using synthetic")
        np.random.seed(42)
        n = 5000
        df = pd.DataFrame({
            "temp_c": np.random.uniform(10, 40, n),
            "humidity": np.random.randint(30, 95, n),
            "pressure_hpa": np.random.uniform(1000, 1025, n),
        })
    else:
        df = load_training_data(data_path)

    features = build_ml_features(df)
    feature_cols = [c for c in features.columns if c not in ["timestamp", "date"]]
    X = features[feature_cols].fillna(0).values

    # Synthetic labels for demo
    y_storm = (features["temp_c"].diff().fillna(0) < -5).astype(int).values
    y_rain = np.clip(features["humidity"].values / 100.0, 0, 1)

    artifacts = Path("ml/models/artifacts")
    artifacts.mkdir(parents=True, exist_ok=True)
    train_storm(X, y_storm, artifacts / "storm_predictor.pkl")
    train_rainfall(X, y_rain, artifacts / "rainfall_forecaster.pkl")
    print("Training complete")


if __name__ == "__main__":
    main()
