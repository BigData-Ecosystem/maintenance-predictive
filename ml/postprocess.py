"""Pure-Python helpers shared by the ML job and tests (no Spark dependency)."""
from __future__ import annotations

from typing import Any, Iterable


def risk_level(probability: float) -> str:
    prob = float(probability)
    if prob >= 0.7:
        return "élevé"
    if prob >= 0.4:
        return "moyen"
    return "faible"


def safe_div(numerator: float, denominator: float, default: float = 0.0) -> float:
    return round(float(numerator) / float(denominator), 6) if denominator else default


def classification_metrics(tp: int, fp: int, fn: int, tn: int) -> dict[str, Any]:
    precision = safe_div(tp, tp + fp)
    recall = safe_div(tp, tp + fn)
    f1 = safe_div(2 * precision * recall, precision + recall) if (precision + recall) else 0.0
    total = tp + fp + fn + tn
    return {
        "tp": int(tp),
        "fp": int(fp),
        "fn": int(fn),
        "tn": int(tn),
        "accuracy": safe_div(tp + tn, total),
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "specificity": safe_div(tn, tn + fp),
    }


def summarize_predictions(predictions: Iterable[dict[str, Any]]) -> dict[str, Any]:
    rows = [dict(p) for p in predictions]
    by_risk = {"élevé": 0, "moyen": 0, "faible": 0}
    machines = set()
    high_machines = set()
    predicted_pos = 0
    actual_pos = 0
    for row in rows:
        prob = float(row.get("probability") or 0.0)
        level = row.get("risk_level") or risk_level(prob)
        if level in by_risk:
            by_risk[level] += 1
        mid = str(row.get("machine_id") or "")
        if mid:
            machines.add(mid)
            if level == "élevé":
                high_machines.add(mid)
        if int(row.get("prediction") or (1 if prob >= 0.5 else 0)) == 1:
            predicted_pos += 1
        if int(row.get("actual_label") or 0) == 1:
            actual_pos += 1
    top = rows[0] if rows else None
    return {
        "total": len(rows),
        "machines": len(machines),
        "high_risk": by_risk["élevé"],
        "medium_risk": by_risk["moyen"],
        "low_risk": by_risk["faible"],
        "high_risk_machines": sorted(high_machines),
        "predicted_positives": predicted_pos,
        "actual_positives": actual_pos,
        "top_prediction": (
            {
                "machine_id": top.get("machine_id"),
                "probability": top.get("probability"),
                "window_end": top.get("window_end"),
            }
            if top
            else None
        ),
    }
