"""
Model drift detection — compare prod vs recent data distributions.
Triggers retrain when drift exceeds threshold.
"""
import numpy as np
from scipy import stats
from typing import Tuple


def psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float:
    """
    Population Stability Index. PSI < 0.1: no action; 0.1-0.25: investigate; > 0.25: retrain.
    """
    breakpoints = np.percentile(expected, np.linspace(0, 100, bins + 1)[1:-1])
    breakpoints = np.unique(breakpoints)
    if len(breakpoints) < 2:
        return 0.0
    e_hist, _ = np.histogram(expected, bins=np.concatenate([[-np.inf], breakpoints, [np.inf]]))
    a_hist, _ = np.histogram(actual, bins=np.concatenate([[-np.inf], breakpoints, [np.inf]]))
    e_pct = (e_hist + 1e-6) / (e_hist.sum() + 1e-6)
    a_pct = (a_hist + 1e-6) / (a_hist.sum() + 1e-6)
    return np.sum((a_pct - e_pct) * np.log(a_pct / e_pct))


def kolmogorov_smirnov_test(baseline: np.ndarray, current: np.ndarray) -> Tuple[float, float]:
    """KS test: (statistic, p-value). Low p-value indicates significant drift."""
    return stats.ks_2samp(baseline, current)


def should_retrain(psi_score: float, ks_pvalue: float, psi_threshold: float = 0.25, ks_threshold: float = 0.05) -> bool:
    return psi_score > psi_threshold or ks_pvalue < ks_threshold
