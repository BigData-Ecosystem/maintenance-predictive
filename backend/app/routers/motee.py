from __future__ import annotations

import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query

from app.artifacts import read_json

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from streaming import inference as stream_inference  # noqa: E402

router = APIRouter(prefix="/api", tags=["Temps réel"])

DEFAULT_THRESHOLDS = {
    "temperature_avg_c": 85.0,
    "vibration_mm_s": 7.0,
    "pressure_low_bar": 3.2,
}
ALLOWED_SEVERITIES = ("critique", "avertissement")
ALLOWED_STATES = ("panne", "alerte", "surveillance", "normal")
ALLOWED_ALERT_SORTS = ("window_end", "window_start", "severity", "machine_id", "count")
ALLOWED_STREAM_SORTS = ("probability", "window_end", "window_start", "machine_id", "count")
ALLOWED_RISK_LEVELS = ("élevé", "moyen", "faible")
ALERT_BOUND_RE = re.compile(r"^\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}(?::\d{2})?)?$")
SEVERITY_RANK = {"critique": 0, "avertissement": 1}


def _normalize_bound(value: str, name: str, *, end_of_day: bool = False) -> str:
    raw = (value or "").strip().replace("T", " ")
    if not raw:
        return ""
    if not ALERT_BOUND_RE.match(raw):
        raise HTTPException(
            status_code=422,
            detail=f"{name} invalide (format attendu: YYYY-MM-DD ou YYYY-MM-DD HH:MM:SS)",
        )
    if len(raw) == 10 and end_of_day:
        raw += " 23:59:59"
    return raw


def _stored_summary() -> dict[str, Any]:
    raw = read_json("alerts_summary.json", {})
    return raw if isinstance(raw, dict) else {}


def _thresholds() -> dict[str, Any]:
    stored = _stored_summary().get("thresholds")
    merged: dict[str, Any] = dict(DEFAULT_THRESHOLDS)
    if isinstance(stored, dict):
        for key, value in stored.items():
            try:
                merged[str(key)] = float(value)
            except (TypeError, ValueError):
                merged[str(key)] = value
    return merged


def _sort_alerts(alerts: list[dict[str, Any]], sort: str, order: str) -> list[dict[str, Any]]:
    if sort not in ALLOWED_ALERT_SORTS:
        raise HTTPException(status_code=422, detail=f"sort invalide: {sort}")
    if order not in ("asc", "desc"):
        raise HTTPException(status_code=422, detail=f"order invalide: {order}")

    def key(a: dict[str, Any]):
        if sort == "severity":
            return (SEVERITY_RANK.get(a.get("severity", ""), 9), a.get("window_end", ""), a.get("machine_id", ""))
        if sort == "count":
            return (int(a.get("count", 0) or 0), a.get("window_end", ""), a.get("machine_id", ""))
        if sort == "machine_id":
            return (str(a.get("machine_id", "")), a.get("window_end", ""))
        return (str(a.get(sort, "")), str(a.get("machine_id", "")))

    return sorted(alerts, key=key, reverse=(order == "desc"))


def _filter_alerts(
    alerts: list[dict[str, Any]],
    *,
    machine_id: str = "",
    severity: str = "",
    alert_type: str = "",
    search: str = "",
    window_from: str = "",
    window_to: str = "",
    min_count: int = 0,
) -> list[dict[str, Any]]:
    filtered = alerts
    if machine_id:
        needle = machine_id.strip().lower()
        filtered = [a for a in filtered if a["machine_id"].lower() == needle]
    if severity:
        sev = severity.strip().lower()
        filtered = [a for a in filtered if a["severity"].lower() == sev]
    if alert_type:
        needle = alert_type.strip().lower()
        filtered = [
            a
            for a in filtered
            if needle in str(a.get("alert_type", "")).lower() or needle in str(a.get("message", "")).lower()
        ]
    if search:
        q = search.strip().lower()
        filtered = [
            a
            for a in filtered
            if q in a["machine_id"].lower()
            or q in str(a.get("message", "")).lower()
            or q in str(a.get("alert_type", "")).lower()
        ]
    if window_from:
        filtered = [a for a in filtered if a["window_end"] >= window_from]
    if window_to:
        filtered = [a for a in filtered if a["window_end"] <= window_to]
    if min_count > 0:
        filtered = [a for a in filtered if int(a.get("count", 0) or 0) >= int(min_count)]
    return filtered


def _filter_predictions(
    predictions: list[dict[str, Any]],
    *,
    machine_id: str = "",
) -> list[dict[str, Any]]:
    if not machine_id:
        return predictions
    needle = machine_id.strip().lower()
    return [p for p in predictions if p["machine_id"].lower() == needle]


def _filter_states(
    states: list[dict[str, Any]],
    *,
    machine_id: str = "",
    status: str = "",
    search: str = "",
) -> list[dict[str, Any]]:
    filtered = states
    if machine_id:
        needle = machine_id.strip().lower()
        filtered = [s for s in filtered if s["machine_id"].lower() == needle]
    if status:
        filtered = [s for s in filtered if s["status"] == status]
    if search:
        q = search.strip().lower()
        filtered = [
            s
            for s in filtered
            if q in s["machine_id"].lower()
            or q in s["status"].lower()
            or q in " ".join(s.get("reasons", [])).lower()
        ]
    return filtered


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


def _load_alerts() -> list[dict[str, Any]]:
    raw = read_json("alerts.json", [])
    if not isinstance(raw, list):
        return []
    alerts: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        alert = dict(item)
        alert["machine_id"] = str(alert.get("machine_id", ""))
        alert["severity"] = str(alert.get("severity", "avertissement"))
        alert["window_start"] = str(alert.get("window_start", ""))
        alert["window_end"] = str(alert.get("window_end", alert.get("alert_time", "")))
        alert["message"] = str(alert.get("message", alert.get("alert_type", "")))
        alert["alert_type"] = str(alert.get("alert_type", alert["message"]))
        for key in (
            "avg_temperature",
            "max_temperature",
            "avg_vibration",
            "max_vibration",
            "avg_pression",
            "min_pression",
        ):
            alert[key] = _to_float(alert.get(key))
        alert["max_panne"] = _to_int(alert.get("max_panne"))
        alert["count"] = _to_int(alert.get("count"))
        alerts.append(alert)
    alerts.sort(key=lambda a: (a["window_end"], a["machine_id"]), reverse=True)
    return alerts


def _load_predictions() -> list[dict[str, Any]]:
    raw = read_json("stream_predictions.json", [])
    if not isinstance(raw, list):
        return []
    predictions: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        pred = dict(item)
        pred["machine_id"] = str(pred.get("machine_id", ""))
        pred["probability"] = round(_to_float(pred.get("probability")), 4)
        pred["prediction"] = _to_int(pred.get("prediction"), 1 if pred["probability"] >= 0.5 else 0)
        pred["window_start"] = str(pred.get("window_start", ""))
        pred["window_end"] = str(pred.get("window_end", ""))
        pred["count"] = _to_int(pred.get("count"))
        pred["risk_level"] = str(
            pred.get("risk_level")
            or ("élevé" if pred["probability"] >= 0.7 else "moyen" if pred["probability"] >= 0.4 else "faible")
        )
        predictions.append(pred)
    predictions.sort(key=lambda p: (p["probability"], p["window_end"]), reverse=True)
    return predictions


def _load_states(
    predictions: list[dict[str, Any]] | None = None,
    thresholds: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    raw = read_json("live_state.json", {})
    if not isinstance(raw, dict) or not raw:
        return []
    if predictions is None:
        predictions = _load_predictions()
    pred_by_machine = {p["machine_id"]: p for p in predictions if p.get("machine_id")}
    thresholds = thresholds or DEFAULT_THRESHOLDS
    states: list[dict[str, Any]] = []
    for mid, item in raw.items():
        if not isinstance(item, dict):
            continue
        state = dict(item)
        state["machine_id"] = str(state.get("machine_id") or mid)
        for key in ("temperature", "vibration", "pression"):
            state[key] = _to_float(state.get(key))
        state["panne"] = _to_int(state.get("panne"))
        pred = pred_by_machine.get(state["machine_id"])
        prob = _to_float(pred.get("probability")) if pred else 0.0
        if pred:
            state["prediction_probability"] = round(prob, 4)
            state["prediction_window_end"] = pred.get("window_end", "")
            state["prediction_risk"] = pred.get("risk_level", "faible")
        else:
            state["prediction_probability"] = None
            state["prediction_window_end"] = ""
            state["prediction_risk"] = None

        reasons: list[str] = []
        if state["panne"] == 1:
            reasons.append("panne en cours")
        if state["temperature"] > thresholds["temperature_avg_c"]:
            reasons.append(f"température {state['temperature']:.1f} °C")
        if state["vibration"] > thresholds["vibration_mm_s"]:
            reasons.append(f"vibration {state['vibration']:.2f} mm/s")
        if state["pression"] < thresholds["pressure_low_bar"]:
            reasons.append(f"pression {state['pression']:.2f} bar")
        if state["panne"] == 1:
            status = "panne"
        elif reasons or prob >= 0.7:
            status = "alerte"
        elif prob >= 0.4:
            status = "surveillance"
        else:
            status = "normal"
        state["status"] = status
        state["reasons"] = reasons
        states.append(state)
    order = {"panne": 0, "alerte": 1, "surveillance": 2, "normal": 3}
    states.sort(
        key=lambda s: (
            order.get(s["status"], 9),
            -(s["prediction_probability"] or 0.0),
            -s["temperature"],
            s["machine_id"],
        )
    )
    return states


def _computed_summary(alerts: list[dict[str, Any]], states: list[dict[str, Any]], predictions: list[dict[str, Any]]) -> dict[str, Any]:
    stored = _stored_summary()
    critical = sum(1 for a in alerts if a["severity"] == "critique")
    warning = sum(1 for a in alerts if a["severity"] != "critique")
    by_machine: dict[str, dict[str, Any]] = {}
    by_severity: dict[str, int] = {}
    for alert in alerts:
        sev = alert["severity"]
        by_severity[sev] = by_severity.get(sev, 0) + 1
        item = by_machine.setdefault(
            alert["machine_id"], {"machine_id": alert["machine_id"], "alerts": 0, "critical": 0, "last_alert": ""}
        )
        item["alerts"] += 1
        if alert["severity"] == "critique":
            item["critical"] += 1
        if alert["window_end"] > item["last_alert"]:
            item["last_alert"] = alert["window_end"]
    status_counts = {status: 0 for status in ALLOWED_STATES}
    for state in states:
        status_counts[state["status"]] = status_counts.get(state["status"], 0) + 1
    prediction_risk_counts = {"élevé": 0, "moyen": 0, "faible": 0}
    for pred in predictions:
        level = pred.get("risk_level", "faible")
        prediction_risk_counts[level] = prediction_risk_counts.get(level, 0) + 1
    latest = alerts[0] if alerts else None
    return {
        **stored,
        "total_alerts": len(alerts),
        "critical_alerts": critical,
        "warning_alerts": warning,
        "by_severity": by_severity,
        "machines_alerted": len(by_machine),
        "top_machines": sorted(by_machine.values(), key=lambda x: (-x["critical"], -x["alerts"], x["machine_id"]))[:15],
        "latest_alert_time": latest["window_end"] if latest else stored.get("latest_alert_time", ""),
        "latest_alert": (
            {
                "key": latest.get("key", ""),
                "machine_id": latest["machine_id"],
                "severity": latest["severity"],
                "window_end": latest["window_end"],
                "message": latest["message"],
            }
            if latest
            else None
        ),
        "live_machines": len(states),
        "machines_in_failure": sum(1 for s in states if s["panne"] == 1),
        "failure_machines": sorted(s["machine_id"] for s in states if s["panne"] == 1),
        "status_counts": status_counts,
        "predictions": len(predictions),
        "high_risk_predictions": sum(1 for p in predictions if p["probability"] >= 0.7),
        "prediction_risk_counts": prediction_risk_counts,
        "thresholds": _thresholds(),
    }


@router.get("/alerts")
def list_alerts(
    machine_id: str = Query("", description="filtre machine_id"),
    severity: str = Query("", description="critique | avertissement"),
    alert_type: str = Query("", description="filtre type/message d'alerte"),
    search: str = Query("", description="recherche dans le message / machine"),
    window_from: str = Query("", description="borne basse window_end"),
    window_to: str = Query("", description="borne haute window_end"),
    min_count: int = Query(0, ge=0, description="nombre minimal de mesures dans la fenêtre"),
    sort: str = Query("window_end", description="window_end | window_start | severity | machine_id | count"),
    order: str = Query("desc", description="asc | desc"),
    offset: int = Query(0, ge=0),
    limit: int = Query(200, ge=1, le=1000),
):
    if severity and severity.strip().lower() not in ALLOWED_SEVERITIES:
        raise HTTPException(status_code=422, detail=f"severity invalide: {severity}")
    if sort not in ALLOWED_ALERT_SORTS:
        raise HTTPException(status_code=422, detail=f"sort invalide: {sort}")
    if order not in ("asc", "desc"):
        raise HTTPException(status_code=422, detail=f"order invalide: {order}")
    w_from = _normalize_bound(window_from, "window_from")
    w_to = _normalize_bound(window_to, "window_to", end_of_day=True)
    if w_from and w_to and w_from > w_to:
        raise HTTPException(status_code=422, detail="window_from doit être <= window_to")

    alerts = _load_alerts()
    predictions = _load_predictions()
    states = _load_states(predictions)
    summary = _computed_summary(alerts, states, predictions)
    filtered = _filter_alerts(
        alerts,
        machine_id=machine_id,
        severity=severity,
        alert_type=alert_type,
        search=search,
        window_from=w_from,
        window_to=w_to,
        min_count=min_count,
    )
    filtered = _sort_alerts(filtered, sort, order)
    page = filtered[offset:offset + limit]
    return {
        "total": len(filtered),
        "total_unfiltered": len(alerts),
        "returned": len(page),
        "offset": offset,
        "limit": limit,
        "sort": sort,
        "order": order,
        "alerts": page,
        "summary": summary,
        "filtered_summary": _computed_summary(filtered, states, predictions),
        "messages": "Aucune alerte" if not alerts else f"{len(alerts)} alerte(s) temps réel",
    }


@router.get("/alerts/summary")
def alerts_summary(
    machine_id: str = Query("", description="filtre machine_id"),
    severity: str = Query("", description="critique | avertissement"),
):
    if severity and severity.strip().lower() not in ALLOWED_SEVERITIES:
        raise HTTPException(status_code=422, detail=f"severity invalide: {severity}")
    alerts = _load_alerts()
    predictions = _load_predictions()
    states = _load_states(predictions)
    filtered = _filter_alerts(alerts, machine_id=machine_id, severity=severity)
    summary = _computed_summary(filtered, states, predictions)
    if machine_id or severity:
        summary["filters"] = {"machine_id": machine_id, "severity": severity}
        summary["total_unfiltered_alerts"] = len(alerts)
    return summary


@router.get("/state")
def live_state(
    machine_id: str = Query("", description="filtre machine_id"),
    status: str = Query("", description="panne | alerte | surveillance | normal"),
    search: str = Query("", description="recherche machine / statut / motif"),
    offset: int = Query(0, ge=0),
    limit: int = Query(500, ge=1, le=2000),
):
    if status and status not in ALLOWED_STATES:
        raise HTTPException(status_code=422, detail=f"status invalide: {status}")
    predictions = _load_predictions()
    thresholds = _thresholds()
    states = _load_states(predictions, thresholds=thresholds)
    filtered = _filter_states(states, machine_id=machine_id, status=status, search=search)
    page = filtered[offset:offset + limit]
    status_counts = {name: 0 for name in ALLOWED_STATES}
    for state in states:
        status_counts[state["status"]] = status_counts.get(state["status"], 0) + 1
    return {
        "count": len(filtered),
        "total_unfiltered": len(states),
        "returned": len(page),
        "offset": offset,
        "limit": limit,
        "machines": page,
        "failed": [s["machine_id"] for s in filtered if s["panne"] == 1],
        "status_counts": status_counts,
        "thresholds": thresholds,
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }


@router.get("/stream/predictions")
def stream_predictions(
    machine_id: str = Query("", description="filtre machine_id"),
    risk_level: str = Query("", description="élevé | moyen | faible"),
    prediction: int | None = Query(None, ge=0, le=1, description="classe prédite"),
    min_probability: float = Query(0.0, ge=0.0, le=1.0),
    max_probability: float = Query(1.0, ge=0.0, le=1.0),
    window_from: str = Query("", description="borne basse window_end (YYYY-MM-DD [HH:MM:SS])"),
    window_to: str = Query("", description="borne haute window_end (YYYY-MM-DD [HH:MM:SS])"),
    sort: str = Query("probability", description="probability | window_end | window_start | machine_id | count"),
    order: str = Query("desc", description="asc | desc"),
    offset: int = Query(0, ge=0),
    limit: int = Query(200, ge=1, le=1000),
):
    if min_probability > max_probability:
        raise HTTPException(status_code=422, detail="min_probability doit être <= max_probability")
    if risk_level and risk_level not in ALLOWED_RISK_LEVELS:
        raise HTTPException(status_code=422, detail=f"risk_level invalide: {risk_level}")
    if sort not in ALLOWED_STREAM_SORTS:
        raise HTTPException(status_code=422, detail=f"sort invalide: {sort}")
    if order not in ("asc", "desc"):
        raise HTTPException(status_code=422, detail=f"order invalide: {order}")
    w_from = _normalize_bound(window_from, "window_from")
    w_to = _normalize_bound(window_to, "window_to", end_of_day=True)
    if w_from and w_to and w_from > w_to:
        raise HTTPException(status_code=422, detail="window_from doit être <= window_to")

    all_rows = _load_predictions()
    filtered = stream_inference.filter_predictions(
        all_rows,
        machine_id=machine_id,
        risk_level=risk_level,
        prediction=prediction,
        min_probability=min_probability,
        max_probability=max_probability,
        window_from=w_from,
        window_to=w_to,
    )
    filtered = stream_inference.sort_predictions(filtered, sort, order)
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
            "prediction": prediction,
            "min_probability": min_probability,
            "max_probability": max_probability,
            "window_from": w_from,
            "window_to": w_to,
        },
        "available": bool(all_rows),
        "predictions": page,
        "summary": stream_inference.summarize_predictions(all_rows),
        "filtered_summary": stream_inference.summarize_predictions(filtered),
    }


@router.get("/realtime")
def realtime(
    limit: int = Query(200, ge=1, le=1000),
    machine_id: str = Query("", description="filtre machine_id sur alertes/états/prédictions"),
    state_limit: int = Query(500, ge=1, le=2000),
):
    alerts = _load_alerts()
    predictions = _load_predictions()
    thresholds = _thresholds()
    states = _load_states(predictions, thresholds=thresholds)
    filtered_alerts = _filter_alerts(alerts, machine_id=machine_id)
    filtered_predictions = _filter_predictions(predictions, machine_id=machine_id)
    filtered_states = _filter_states(states, machine_id=machine_id)
    summary = _computed_summary(alerts, states, predictions)
    status_counts = {name: 0 for name in ALLOWED_STATES}
    for state in filtered_states:
        status_counts[state["status"]] = status_counts.get(state["status"], 0) + 1
    return {
        "summary": summary,
        "alerts": filtered_alerts[:limit],
        "alerts_total": len(filtered_alerts),
        "states": filtered_states[:state_limit],
        "states_total": len(filtered_states),
        "predictions": filtered_predictions[:limit],
        "predictions_total": len(filtered_predictions),
        "status_counts": status_counts,
        "thresholds": thresholds,
        "filters": {"machine_id": machine_id},
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }
