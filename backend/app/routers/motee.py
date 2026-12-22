from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Query

from app.artifacts import read_json

router = APIRouter(prefix="/api", tags=["Temps réel"])

DEFAULT_THRESHOLDS = {
    "temperature_avg_c": 85.0,
    "vibration_mm_s": 7.0,
    "pressure_low_bar": 3.2,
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


def _load_states(predictions: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    raw = read_json("live_state.json", {})
    if not isinstance(raw, dict) or not raw:
        return []
    if predictions is None:
        predictions = _load_predictions()
    pred_by_machine = {p["machine_id"]: p for p in predictions if p.get("machine_id")}
    thresholds = DEFAULT_THRESHOLDS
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
    stored = read_json("alerts_summary.json", {}) or {}
    critical = sum(1 for a in alerts if a["severity"] == "critique")
    by_machine: dict[str, dict[str, Any]] = {}
    for alert in alerts:
        item = by_machine.setdefault(
            alert["machine_id"], {"machine_id": alert["machine_id"], "alerts": 0, "critical": 0, "last_alert": ""}
        )
        item["alerts"] += 1
        if alert["severity"] == "critique":
            item["critical"] += 1
        if alert["window_end"] > item["last_alert"]:
            item["last_alert"] = alert["window_end"]
    return {
        **stored,
        "total_alerts": len(alerts),
        "critical_alerts": critical,
        "warning_alerts": len(alerts) - critical,
        "machines_alerted": len(by_machine),
        "top_machines": sorted(by_machine.values(), key=lambda x: (-x["critical"], -x["alerts"], x["machine_id"]))[:15],
        "latest_alert_time": alerts[0]["window_end"] if alerts else stored.get("latest_alert_time", ""),
        "live_machines": len(states),
        "machines_in_failure": sum(1 for s in states if s["panne"] == 1),
        "failure_machines": sorted(s["machine_id"] for s in states if s["panne"] == 1),
        "predictions": len(predictions),
        "high_risk_predictions": sum(1 for p in predictions if p["probability"] >= 0.7),
        "thresholds": {**DEFAULT_THRESHOLDS, **(stored.get("thresholds") or {})},
    }


@router.get("/alerts")
def list_alerts(
    machine_id: str = Query("", description="filtre machine_id"),
    severity: str = Query("", description="critique | avertissement"),
    search: str = Query("", description="recherche dans le message / machine"),
    limit: int = Query(200, ge=1, le=1000),
):
    alerts = _load_alerts()
    predictions = _load_predictions()
    states = _load_states(predictions)
    summary = _computed_summary(alerts, states, predictions)
    filtered = alerts
    if machine_id:
        filtered = [a for a in filtered if a["machine_id"].lower() == machine_id.lower()]
    if severity:
        filtered = [a for a in filtered if a["severity"] == severity]
    if search:
        q = search.strip().lower()
        filtered = [a for a in filtered if q in a["machine_id"].lower() or q in a["message"].lower()]
    return {
        "total": len(filtered),
        "total_unfiltered": len(alerts),
        "alerts": filtered[:limit],
        "summary": summary,
        "messages": "Aucune alerte" if not alerts else f"{len(alerts)} alerte(s) temps réel",
    }


@router.get("/alerts/summary")
def alerts_summary():
    alerts = _load_alerts()
    predictions = _load_predictions()
    states = _load_states(predictions)
    return _computed_summary(alerts, states, predictions)


@router.get("/state")
def live_state(limit: int = Query(500, ge=1, le=2000)):
    predictions = _load_predictions()
    states = _load_states(predictions)
    return {
        "count": len(states),
        "machines": states[:limit],
        "failed": [s["machine_id"] for s in states if s["panne"] == 1],
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }


@router.get("/stream/predictions")
def stream_predictions(limit: int = Query(200, ge=1, le=1000)):
    predictions = _load_predictions()
    return {"total": len(predictions), "predictions": predictions[:limit]}


@router.get("/realtime")
def realtime(limit: int = Query(200, ge=1, le=1000)):
    alerts = _load_alerts()
    predictions = _load_predictions()
    states = _load_states(predictions)
    summary = _computed_summary(alerts, states, predictions)
    return {
        "summary": summary,
        "alerts": alerts[:limit],
        "states": states,
        "predictions": predictions[:limit],
        "thresholds": summary["thresholds"],
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }
