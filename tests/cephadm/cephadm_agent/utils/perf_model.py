"""Parameterized perf-model gates (HRN-A6.2 / IBMCEPHQE-27484).

Converts the audit's per-mechanism formulas (M1 replay rate, F2
per-anchor opens, RM3 dead time, V4 knee, ...) into ``time = a + b*N``
predictions whose constants are MEASURED, not assumed:

- first runs RECORD: >= 2 (N, time) points fit a line, constants stored
  in a JSON model file (a, b, n_points, last_fit);
- later runs GATE: a measurement whose implied time drifts more than
  the tolerance from the model's prediction is flagged, with the
  expected/actual numbers - the "record constants from first runs, gate
  drift thereafter" discipline (gaps-register item 3).

Pure stdlib; the model file is plain JSON so two-run compares and the
collate helper can consume it directly.
"""

from __future__ import annotations

import json
import os
from typing import Any, Dict, List, Optional, Tuple


def fit_linear(points: List[Tuple[float, float]]) -> Optional[Tuple[float, float]]:
    """Least-squares (a, b) for time = a + b*N; None when degenerate."""
    points = [
        (float(n), float(t)) for n, t in points if n is not None and t is not None
    ]
    if len(points) < 2:
        return None
    n_count = float(len(points))
    mean_n = sum(p[0] for p in points) / n_count
    mean_t = sum(p[1] for p in points) / n_count
    var_n = sum((p[0] - mean_n) ** 2 for p in points)
    if var_n == 0:
        return None
    cov = sum((p[0] - mean_n) * (p[1] - mean_t) for p in points)
    b = cov / var_n
    return (mean_t - b * mean_n, b)


def predict(model: Dict[str, Any], n: float) -> Optional[float]:
    """Model dict -> predicted time at N (None when not fitted yet)."""
    if model.get("a") is None or model.get("b") is None:
        return None
    return float(model["a"]) + float(model["b"]) * float(n)


def load_models(path: str) -> Dict[str, Any]:
    """Model file -> {model_key: {a, b, points, ...}}; {} when absent."""
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def save_models(path: str, models: Dict[str, Any]) -> None:
    tmp = "{0}.tmp".format(path)
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(models, fh, indent=2, sort_keys=True)
        fh.write("\n")
    os.replace(tmp, path)


def record_or_gate(
    models: Dict[str, Any],
    key: str,
    n: float,
    measured_time: float,
    tolerance_pct: float = 10.0,
    min_fit_points: int = 2,
) -> Dict[str, Any]:
    """One measurement against one model.

    Returns the decision dict and UPDATES ``models`` in place (append
    the point; fit when unfitted). Decision "record" while the model
    has fewer than ``min_fit_points`` points (or is unfittable), "pass"
    when |measured - predicted|/predicted <= tolerance_pct, "drift"
    otherwise - the caller decides whether drift fails the case or
    warns (the ladder gates on baseline percentages; perf-model drift
    starts as evidence).
    """
    model = models.setdefault(key, {"a": None, "b": None, "points": []})
    points = model["points"]
    points.append({"n": float(n), "time_sec": float(measured_time)})
    decision = "record"
    expected = None
    if len(points) >= min_fit_points:
        fit = fit_linear([(p["n"], p["time_sec"]) for p in points])
        if fit is not None:
            # refit on all points; the gate uses the PREVIOUS fit so a
            # single wild point cannot silently redefine the model
            prev_a, prev_b = model.get("a"), model.get("b")
            model["a"], model["b"] = round(fit[0], 6), round(fit[1], 6)
            if prev_a is not None and prev_b is not None:
                expected = prev_a + prev_b * float(n)
                if expected > 0:
                    drift_pct = 100.0 * abs(measured_time - expected) / expected
                    decision = "pass" if drift_pct <= tolerance_pct else "drift"
                    if decision == "drift":
                        return {
                            "decision": "drift",
                            "key": key,
                            "n": float(n),
                            "measured_sec": float(measured_time),
                            "predicted_sec": round(expected, 6),
                            "drift_pct": round(drift_pct, 2),
                        }
    return {
        "decision": decision,
        "key": key,
        "n": float(n),
        "measured_sec": float(measured_time),
        "predicted_sec": round(expected, 6) if expected is not None else None,
    }
