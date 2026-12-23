"""API Machine Learning — métriques du modèle Random Forest et prédictions hors-ligne."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Query

from app.artifacts import read_json

router = APIRouter(prefix="/api", tags=["Machine learning"])

DEFAULT_FEATURES = [
    "temperature_mean_30m",
    "temperature_std_30m",
    "temperature_max_30m",
    "temperature_range_30m",
    "vibration_mean_30m",
    "vibration_std_30m",
    "vibration_max_30m",
    "vibration_range_30m",
    "pression_mean_30m",
    "pression_std_30m",
    "pression_max_30m",
    "pression_range_30m",
]

EMPTY_METRICS: dict[str, Any] = {
    "model": "RandomForestClassifier (Spark MLlib)",
    "dataset": {"features": DEFAULT_FEATURES},
    "metrics": {},
    "thresholds": [],
    "feature_importance": [],
    "predictions_summary": {},
}


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _load_metrics() -> dict[str, Any]:
    raw = read_json("model_metrics.json", None)
    if not isinstance(raw, dict):
        return {}
    return raw


def _load_predictions() -> list[dict[str, Any]]:
    raw = read_json("predictions.json", [])
    if not isinstance(raw, list):
        return []
    rows: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        row = dict(item)
        prob = round(_to_float(row.get("probability")), 4)
        row["machine_id"] = str(row.get("machine_id", ""))
        row["probability"] = prob
        row["prediction"] = _to_int(row.get("prediction"), 1 if prob >= 0.5 else 0)
        row["actual_label"] = _to_int(row.get("actual_label"), 0)
        row["window_start"] = str(row.get("window_start", ""))
        row["window_end"] = str(row.get("window_end", ""))
        row["count"] = _to_int(row.get("count"))
        row["risk_level"] = str(
            row.get("risk_level") or ("élevé" if prob >= 0.7 else "moyen" if prob >= 0.4 else "faible")
        )
        rows.append(row)
    rows.sort(key=lambda r: (r["probability"], r["window_end"]), reverse=True)
    return rows


def _summary(predictions: list[dict[str, Any]], metrics: dict[str, Any]) -> dict[str, Any]:
    by_risk = {"élevé": 0, "moyen": 0, "faible": 0}
    machines: dict[str, dict[str, Any]] = {}
    predicted_pos = 0
    actual_pos = 0
    for row in predictions:
        level = row["risk_level"]
        if level in by_risk:
            by_risk[level] += 1
        mid = row["machine_id"]
        if mid:
            item = machines.setdefault(
                mid, {"machine_id": mid, "predictions": 0, "high_risk": 0, "max_probability": 0.0}
            )
            item["predictions"] += 1
            if level == "élevé":
                item["high_risk"] += 1
            item["max_probability"] = max(item["max_probability"], row["probability"])
        if row["prediction"] == 1:
            predicted_pos += 1
        if row["actual_label"] == 1:
            actual_pos += 1
    top_machines = sorted(
        machines.values(), key=lambda m: (-m["max_probability"], -m["high_risk"], m["machine_id"])
    )[:15]
    for item in top_machines:
        item["max_probability"] = round(item["max_probability"], 4)
    top = predictions[0] if predictions else None
    stored = metrics.get("predictions_summary") if isinstance(metrics.get("predictions_summary"), dict) else {}
    computed = {
        "total": len(predictions),
        "machines": len(machines),
        "high_risk": by_risk["élevé"],
        "medium_risk": by_risk["moyen"],
        "low_risk": by_risk["faible"],
        "high_risk_machines": sorted(
            {r["machine_id"] for r in predictions if r["risk_level"] == "élevé" and r["machine_id"]}
        ),
        "predicted_positives": predicted_pos,
        "actual_positives": actual_pos,
        "top_prediction": (
            {
                "machine_id": top["machine_id"],
                "probability": top["probability"],
                "window_end": top["window_end"],
            }
            if top
            else None
        ),
        "top_machines": top_machines,
    }
    return {**stored, **computed}


def _risk_bands(predictions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    bands = [("0-0.2", 0.0, 0.2), ("0.2-0.4", 0.2, 0.4), ("0.4-0.7", 0.4, 0.7), ("0.7-1.0", 0.7, 1.000001)]
    out = []
    for label, low, high in bands:
        members = [r for r in predictions if low <= r["probability"] < high]
        out.append(
            {
                "band": label,
                "count": len(members),
                "positive_predictions": sum(1 for r in members if r["prediction"] == 1),
                "actual_failures": sum(1 for r in members if r["actual_label"] == 1),
            }
        )
    return out


def _threshold_curve(predictions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not predictions:
        return []
    out = []
    for threshold in (0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9):
        tp = fp = fn = tn = 0
        for row in predictions:
            pred = row["probability"] >= threshold
            actual = row["actual_label"] == 1
            if pred and actual:
                tp += 1
            elif pred and not actual:
                fp += 1
            elif not pred and actual:
                fn += 1
            else:
                tn += 1
            precision = round(tp / (tp + fp), 6) if (tp + fp) else 0.0
            recall = round(tp / (tp + fn), 6) if (tp + fn) else 0.0
        out.append(
            {
                "threshold": threshold,
                "flagged": tp + fp,
                "tp": tp,
                "fp": fp,
                "fn": fn,
                "tn": tn,
                "precision": precision,
                "recall": recall,
            }
        )
    return out


def _machine_risk(predictions: list[dict[str, Any]], top_n: int = 15) -> list[dict[str, Any]]:
    machines: dict[str, dict[str, Any]] = {}
    for row in predictions:
        mid = row["machine_id"]
        if not mid:
            continue
        item = machines.setdefault(
            mid,
            {"machine_id": mid, "predictions": 0, "high_risk": 0, "max_probability": 0.0, "latest_window_end": ""},
        )
        item["predictions"] += 1
        if row["risk_level"] == "élevé":
            item["high_risk"] += 1
        item["max_probability"] = max(item["max_probability"], row["probability"])
        item["latest_window_end"] = max(item["latest_window_end"], row["window_end"])
    ordered = sorted(machines.values(), key=lambda m: (-m["max_probability"], -m["high_risk"], m["machine_id"]))
    for item in ordered[: max(0, int(top_n))]:
        item["max_probability"] = round(float(item["max_probability"]), 4)
    return ordered[: max(0, int(top_n))]


@router.get("/model")
def model_metrics() -> dict[str, Any]:
    metrics = _load_metrics()
    predictions = _load_predictions()
    available = bool(metrics)
    if not available:
        return {"available": False, **EMPTY_METRICS, "predictions_summary": _summary(predictions, {})}
    payload = dict(metrics)
    payload["available"] = True
    payload["predictions_summary"] = _summary(predictions, payload)
    return payload


@router.get("/model/features")
def model_features() -> dict[str, Any]:
    metrics = _load_metrics()
    dataset = metrics.get("dataset") if isinstance(metrics.get("dataset"), dict) else {}
    label = metrics.get("label") if isinstance(metrics.get("label"), dict) else {}
    params = metrics.get("params") if isinstance(metrics.get("params"), dict) else {}
    features = metrics.get("feature_importance") if isinstance(metrics.get("feature_importance"), list) else []
    return {
        "available": bool(metrics),
        "features": features,
        "feature_columns": dataset.get("features") or DEFAULT_FEATURES,
        "label": label,
        "params": params,
        "split": dataset.get("split") or {},
    }


@router.get("/predictions")
def list_predictions(
    machine_id: str = Query("", description="filtre machine_id"),
    risk_level: str = Query("", description="élevé | moyen | faible"),
    actual_label: int | None = Query(None, description="1 = panne réelle dans les 30 min"),
    min_probability: float = Query(0.0, ge=0.0, le=1.0),
    limit: int = Query(200, ge=1, le=1000),
) -> dict[str, Any]:
    all_rows = _load_predictions()
    metrics = _load_metrics()
    filtered = all_rows
    if machine_id:
        filtered = [r for r in filtered if r["machine_id"].lower() == machine_id.lower()]
    if risk_level:
        filtered = [r for r in filtered if r["risk_level"] == risk_level]
    if actual_label is not None:
        filtered = [r for r in filtered if r["actual_label"] == int(actual_label)]
    if min_probability > 0:
        filtered = [r for r in filtered if r["probability"] >= min_probability]
    return {
        "total": len(filtered),
        "total_unfiltered": len(all_rows),
        "available": bool(all_rows),
        "predictions": filtered[:limit],
        "summary": _summary(all_rows, metrics),
    }


@router.get("/predictions/summary")
def predictions_summary() -> dict[str, Any]:
    all_rows = _load_predictions()
    metrics = _load_metrics()
    m = metrics.get("metrics") if isinstance(metrics.get("metrics"), dict) else {}
    return {
        "available": bool(all_rows) or bool(metrics),
        "summary": _summary(all_rows, metrics),
        "metrics": m,
        "thresholds": metrics.get("thresholds") if isinstance(metrics.get("thresholds"), list) else [],
        "risk_bands": _risk_bands(all_rows),
        "threshold_curve": _threshold_curve(all_rows),
        "machine_risk": _machine_risk(all_rows),
        "model": metrics.get("model", EMPTY_METRICS["model"]),
        "generated_at": metrics.get("generated_at", ""),
    }
