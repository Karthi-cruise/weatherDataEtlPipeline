"""
Storm predictor — binary classification: storm likely in next 6h.
Uses temp drop, pressure drop, humidity spike as signals.
"""
import pickle
from pathlib import Path
from typing import Optional

import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, roc_auc_score


def train(features: np.ndarray, labels: np.ndarray, model_path: Optional[Path] = None) -> RandomForestClassifier:
    X_train, X_test, y_train, y_test = train_test_split(features, labels, test_size=0.2, random_state=42)
    model = RandomForestClassifier(n_estimators=100, max_depth=10, random_state=42)
    model.fit(X_train, y_train)
    pred = model.predict(X_test)
    print(classification_report(y_test, pred))
    print("ROC-AUC:", roc_auc_score(y_test, model.predict_proba(X_test)[:, 1]))
    if model_path:
        model_path.parent.mkdir(parents=True, exist_ok=True)
        with open(model_path, "wb") as f:
            pickle.dump(model, f)
    return model


def predict(model_path: Path, features: np.ndarray) -> np.ndarray:
    with open(model_path, "rb") as f:
        model = pickle.load(f)
    return model.predict_proba(features)[:, 1]


if __name__ == "__main__":
    # Demo with synthetic data
    X = np.random.randn(1000, 10)
    y = (X[:, 0] + X[:, 1] < 0).astype(int)  # Dummy labels
    train(X, y, Path("ml/models/artifacts/storm_predictor.pkl"))
