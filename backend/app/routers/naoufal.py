"""API Machine Learning — métriques du modèle Random Forest et prédictions hors-ligne."""
from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query

from app.artifacts import read_json

ROOT = Path(__file__).resolve().parents[3]
for _path in (ROOT, ROOT / "ml"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from ml import features as ml_features  # noqa: E402

router = APIRouter(prefix="/api", tags=["Machine learning"])

ALLOWED_RISK_LEVELS = ("élevé", "moyen", "faible")
ALLOWED_SORTS = ("probability", "window_end", "window_start", "machine_id", "count", "actual_label")
BOUND_RE = re.compile(r"^\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}(?::\d{2})?)?$")


def _normalize_bound(value: str, name: str, *, end_of_day: bool = False) -> str:
    raw = (value or "").strip().replace("T", " ")
    if not raw:
        return ""
    if not BOUND_RE.match(raw):
        raise HTTPException(
            status_code=422,
            detail=f"{name} invalide (format attendu: YYYY-MM-DD ou YYYY-MM-DD HH:MM:SS)",
        )
    if len(raw) == 10 and end_of_day:
        raw += " 23:59:59"
    return raw


def _sort_predictions(rows: list[dict[str, Any]], sort: str, order: str) -> list[dict[str, Any]]:
    if sort not in ALLOWED_SORTS:
        raise HTTPException(status_code=422, detail=f"sort invalide: {sort}")
    if order not in ("asc", "desc"):
        raise HTTPException(status_code=422, detail=f"order invalide: {order}")
    numeric = sort in ("probability", "count", "actual_label")
    if numeric:
        key = lambda r: (float(r.get(sort) or 0), r.get("window_end", ""), r.get("machine_id", ""))
    else:
        key = lambda r: (str(r.get(sort, "")), r.get("machine_id", ""))
    return sorted(rows, key=key, reverse=(order == "desc"))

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
        f1 = round(2 * precision * recall / (precision + recall), 6) if (precision + recall) else 0.0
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
                "f1": f1,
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
    manifest = read_json("model_manifest.json", {})
    manifest = manifest if isinstance(manifest, dict) else {}
    contract = ml_features.feature_contract()
    validation = (
        ml_features.validate_model_contract(manifest, metrics)
        if manifest
        else {
            "valid": False,
            "checks_total": 0,
            "checks_passed": 0,
            "checks": [],
            "issues": ["model_manifest.json absent"],
            "contract": contract,
        }
    )
    available = bool(metrics)
    if not available:
        return {
            "available": False,
            **EMPTY_METRICS,
            "predictions_summary": _summary(predictions, {}),
            "contract": contract,
            "manifest": manifest,
            "validation": validation,
        }
    payload = dict(metrics)
    payload["available"] = True
    payload["predictions_summary"] = _summary(predictions, payload)
    payload["contract"] = contract
    payload["manifest"] = manifest
    payload["validation"] = validation
    return payload


@router.get("/model/features")
def model_features() -> dict[str, Any]:
    metrics = _load_metrics()
    dataset = metrics.get("dataset") if isinstance(metrics.get("dataset"), dict) else {}
    label = metrics.get("label") if isinstance(metrics.get("label"), dict) else {}
    params = metrics.get("params") if isinstance(metrics.get("params"), dict) else {}
    features = metrics.get("feature_importance") if isinstance(metrics.get("feature_importance"), list) else []
    contract = ml_features.feature_contract()
    manifest = read_json("model_manifest.json", {})
    manifest = manifest if isinstance(manifest, dict) else {}
    parity = read_json("feature_parity.json", {})
    parity = parity if isinstance(parity, dict) else {}
    deployment = (
        manifest.get("deployment")
        if isinstance(manifest.get("deployment"), dict)
        else contract.get("deployment", {})
    )
    return {
        "available": bool(metrics),
        "features": features,
        "feature_columns": dataset.get("features") or DEFAULT_FEATURES,
        "feature_names": list(ml_features.FEATURE_COLS),
        "definitions": contract["definitions"],
        "contract": contract,
        "deployment": deployment,
        "min_count": contract["min_count"],
        "label": label or contract["label"],
        "params": params,
        "split": dataset.get("split") or {},
        "manifest": manifest,
        "parity": parity,
        "parity_available": bool(parity.get("valid")),
    }


@router.get("/predictions")
def list_predictions(
    machine_id: str = Query("", description="filtre machine_id"),
    risk_level: str = Query("", description="élevé | moyen | faible"),
    actual_label: int | None = Query(None, ge=0, le=1, description="1 = panne réelle dans les 30 min"),
    prediction: int | None = Query(None, ge=0, le=1, description="classe prédite"),
    min_probability: float = Query(0.0, ge=0.0, le=1.0),
    max_probability: float = Query(1.0, ge=0.0, le=1.0),
    window_from: str = Query("", description="borne basse window_end (YYYY-MM-DD [HH:MM:SS])"),
    window_to: str = Query("", description="borne haute window_end (YYYY-MM-DD [HH:MM:SS])"),
    sort: str = Query("probability", description="probability | window_end | window_start | machine_id | count"),
    order: str = Query("desc", description="asc | desc"),
    offset: int = Query(0, ge=0),
    limit: int = Query(200, ge=1, le=1000),
) -> dict[str, Any]:
    if min_probability > max_probability:
        raise HTTPException(status_code=422, detail="min_probability doit être <= max_probability")
    if risk_level and risk_level not in ALLOWED_RISK_LEVELS:
        raise HTTPException(status_code=422, detail=f"risk_level invalide: {risk_level}")
    if sort not in ALLOWED_SORTS:
        raise HTTPException(status_code=422, detail=f"sort invalide: {sort}")
    if order not in ("asc", "desc"):
        raise HTTPException(status_code=422, detail=f"order invalide: {order}")
    w_from = _normalize_bound(window_from, "window_from")
    w_to = _normalize_bound(window_to, "window_to", end_of_day=True)
    if w_from and w_to and w_from > w_to:
        raise HTTPException(status_code=422, detail="window_from doit être <= window_to")

    all_rows = _load_predictions()
    metrics = _load_metrics()
    filtered = all_rows
    if machine_id:
        needle = machine_id.strip().lower()
        filtered = [r for r in filtered if r["machine_id"].lower() == needle]
    if risk_level:
        filtered = [r for r in filtered if r["risk_level"] == risk_level]
    if actual_label is not None:
        filtered = [r for r in filtered if r["actual_label"] == int(actual_label)]
    if prediction is not None:
        filtered = [r for r in filtered if r["prediction"] == int(prediction)]
    if min_probability > 0:
        filtered = [r for r in filtered if r["probability"] >= min_probability]
    if max_probability < 1.0:
        filtered = [r for r in filtered if r["probability"] <= max_probability]
    if w_from:
        filtered = [r for r in filtered if r["window_end"] >= w_from]
    if w_to:
        filtered = [r for r in filtered if r["window_end"] <= w_to]

    filtered = _sort_predictions(filtered, sort, order)
    total = len(filtered)
    page = filtered[offset:offset + limit]
    return {
        "total": total,
        "total_unfiltered": len(all_rows),
        "returned": len(page),
        "offset": offset,
        "limit": limit,
        "sort": sort,
        "order": order,
        "filters": {
            "machine_id": machine_id,
            "risk_level": risk_level,
            "actual_label": actual_label,
            "prediction": prediction,
            "min_probability": min_probability,
            "max_probability": max_probability,
            "window_from": w_from,
            "window_to": w_to,
        },
        "available": bool(all_rows),
        "predictions": page,
        "summary": _summary(all_rows, metrics),
        "filtered_summary": _summary(filtered, metrics),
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
