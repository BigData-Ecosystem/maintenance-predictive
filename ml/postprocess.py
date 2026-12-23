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

def probability_bands(predictions: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Distribution of predictions over readable probability bands."""
    bands = [
        ("0-0.2", 0.0, 0.2),
        ("0.2-0.4", 0.2, 0.4),
        ("0.4-0.7", 0.4, 0.7),
        ("0.7-1.0", 0.7, 1.000001),
    ]
    rows = [dict(p) for p in predictions]
    out = []
    for label, low, high in bands:
        members = [r for r in rows if low <= float(r.get("probability") or 0.0) < high]
        out.append(
            {
                "band": label,
                "count": len(members),
                "positive_predictions": sum(
                    1 for r in members
                    if int(r.get("prediction") or (1 if float(r.get("probability") or 0.0) >= 0.5 else 0)) == 1
                ),
                "actual_failures": sum(1 for r in members if int(r.get("actual_label") or 0) == 1),
            }
        )
    return out


def summarize_by_machine(
    predictions: Iterable[dict[str, Any]],
    top_n: int = 15,
) -> list[dict[str, Any]]:
    """Aggregate predictions per machine, highest risk first."""
    machines: dict[str, dict[str, Any]] = {}
    for row in predictions:
        mid = str(row.get("machine_id") or "")
        if not mid:
            continue
        prob = float(row.get("probability") or 0.0)
        level = str(row.get("risk_level") or risk_level(prob))
        item = machines.setdefault(
            mid,
            {
                "machine_id": mid,
                "predictions": 0,
                "high_risk": 0,
                "medium_risk": 0,
                "low_risk": 0,
                "max_probability": 0.0,
                "latest_window_end": "",
            },
        )
        item["predictions"] += 1
        if level == "élevé":
            item["high_risk"] += 1
        elif level == "moyen":
            item["medium_risk"] += 1
        else:
            item["low_risk"] += 1
        item["max_probability"] = max(item["max_probability"], prob)
        item["latest_window_end"] = max(item["latest_window_end"], str(row.get("window_end") or ""))
    ordered = sorted(
        machines.values(),
        key=lambda m: (-m["max_probability"], -m["high_risk"], m["machine_id"]),
    )[: max(0, int(top_n))]
    for item in ordered:
        item["max_probability"] = round(float(item["max_probability"]), 4)
    return ordered


def alert_threshold_table(predictions: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Offline precision/recall curve over probability thresholds."""
    rows = [dict(p) for p in predictions if "actual_label" in p]
    if not rows:
        return []
    total_pos = sum(1 for r in rows if int(r.get("actual_label") or 0) == 1)
    total_neg = len(rows) - total_pos
    out: list[dict[str, Any]] = []
    for threshold in (0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9):
        tp = fp = fn = tn = 0
        for row in rows:
            pred = float(row.get("probability") or 0.0) >= threshold
            actual = int(row.get("actual_label") or 0) == 1
            if pred and actual:
                tp += 1
            elif pred and not actual:
                fp += 1
            elif not pred and actual:
                fn += 1
            else:
                tn += 1
        stats = classification_metrics(tp, fp, fn, tn)
        stats.update({"threshold": threshold, "flagged": tp + fp, "actual_positives": total_pos, "actual_negatives": total_neg})
        out.append(stats)
    return out
