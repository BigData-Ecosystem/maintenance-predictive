"""HBase / JSON artifact writer helpers for Spark Structured Streaming."""
from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

REVERSE_MAX_MS = 9_999_999_999_999


def reverse_ts_ms(epoch_ms: int) -> str:
    """Clé temporelle inversée sur 13 chiffres (le plus récent trie en premier)."""
    epoch_ms = int(epoch_ms)
    return str(max(0, REVERSE_MAX_MS - epoch_ms)).zfill(13)


def hbase_row_key(machine_id: str, epoch_ms: int) -> str:
    return f"{machine_id}#{reverse_ts_ms(epoch_ms)}"


def _to_ms(value: Any) -> int:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return int(value.timestamp() * 1000)
    if isinstance(value, (int, float)):
        return int(value)
    # ISO string fallback
    text = str(value).replace("Z", "+00:00")
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def iso_from_value(value: Any) -> str:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return str(value)


def atomic_write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2, default=str)
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass


def _read_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        with path.open(encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, json.JSONDecodeError):
        return default


def update_live_state(output_dir: str, states: list[dict]) -> None:
    out = Path(output_dir)
    path = out / "live_state.json"
    data = _read_json(path, {})
    if not isinstance(data, dict):
        data = {}
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    for st in states:
        mid = st["machine_id"]
        prev = data.get(mid)
        if prev and str(prev.get("event_time", "")) > str(st.get("event_time", "")):
            continue
        data[mid] = {
            "machine_id": mid,
            "event_time": st["event_time"],
            "temperature": round(float(st["temperature"]), 2),
            "vibration": round(float(st["vibration"]), 3),
            "pression": round(float(st["pression"]), 3),
            "panne": int(st.get("panne", 0)),
            "updated_at": now,
        }
    atomic_write_json(path, dict(sorted(data.items())))
    refresh_summary(output_dir)


def upsert_alerts(output_dir: str, alerts: list[dict], max_items: int = 500) -> None:
    out = Path(output_dir)
    path = out / "alerts.json"
    existing = _read_json(path, [])
    by_key = {}
    if isinstance(existing, list):
        for a in existing:
            if isinstance(a, dict) and a.get("key"):
                by_key[a["key"]] = a
    for a in alerts:
        by_key[a["key"]] = a
    items = sorted(by_key.values(), key=lambda a: str(a.get("window_end", "")), reverse=True)[:max_items]
    atomic_write_json(path, items)
    # also append a compact stream history
    if alerts:
        hist = out / "alerts_history.jsonl"
        hist.parent.mkdir(parents=True, exist_ok=True)
        with hist.open("a", encoding="utf-8") as fh:
            for a in alerts:
                fh.write(json.dumps(a, ensure_ascii=False, default=str) + "\n")
    refresh_summary(output_dir)


def upsert_predictions(output_dir: str, predictions: list[dict]) -> None:
    out = Path(output_dir)
    path = out / "stream_predictions.json"
    existing = _read_json(path, [])
    by_machine = {}
    if isinstance(existing, list):
        for p in existing:
            if isinstance(p, dict) and p.get("machine_id"):
                by_machine[p["machine_id"]] = p
    for p in predictions:
        prev = by_machine.get(p["machine_id"])
        if prev and str(prev.get("window_end", "")) > str(p.get("window_end", "")):
            continue
        by_machine[p["machine_id"]] = p
    items = sorted(
        by_machine.values(),
        key=lambda p: (float(p.get("probability", 0)), str(p.get("window_end", ""))),
        reverse=True,
    )
    atomic_write_json(path, items)
    if predictions:
        hist = out / "stream_predictions_history.jsonl"
        hist.parent.mkdir(parents=True, exist_ok=True)
        with hist.open("a", encoding="utf-8") as fh:
            for p in predictions:
                fh.write(json.dumps(p, ensure_ascii=False, default=str) + "\n")
    refresh_summary(output_dir)


def refresh_summary(output_dir: str) -> dict:
    """Recalcule alerts_summary.json à partir des artefacts temps réel."""
    out = Path(output_dir)
    alerts = _read_json(out / "alerts.json", [])
    states = _read_json(out / "live_state.json", {})
    predictions = _read_json(out / "stream_predictions.json", [])
    if not isinstance(alerts, list):
        alerts = []
    if not isinstance(states, dict):
        states = {}
    if not isinstance(predictions, list):
        predictions = []

    critical = [a for a in alerts if a.get("severity") == "critique"]
    warning = [a for a in alerts if a.get("severity") != "critique"]
    by_machine: dict[str, dict] = {}
    for a in alerts:
        mid = str(a.get("machine_id", ""))
        item = by_machine.setdefault(mid, {"machine_id": mid, "alerts": 0, "critical": 0, "last_alert": ""})
        item["alerts"] += 1
        if a.get("severity") == "critique":
            item["critical"] += 1
        last = str(a.get("window_end") or a.get("alert_time") or "")
        if last > item["last_alert"]:
            item["last_alert"] = last
    top_machines = sorted(by_machine.values(), key=lambda x: (-x["critical"], -x["alerts"], x["machine_id"]))[:15]
    latest_alert = max((str(a.get("window_end") or a.get("alert_time") or "") for a in alerts), default="")
    state_list = list(states.values()) if states else []
    in_failure = [s for s in state_list if int(s.get("panne") or 0) == 1]
    high_risk = [p for p in predictions if float(p.get("probability") or 0) >= 0.7]
    summary = {
        "total_alerts": len(alerts),
        "critical_alerts": len(critical),
        "warning_alerts": len(warning),
        "machines_alerted": len({a.get("machine_id") for a in alerts if a.get("machine_id")}),
        "top_machines": top_machines,
        "latest_alert_time": latest_alert,
        "live_machines": len(state_list),
        "machines_in_failure": len(in_failure),
        "failure_machines": sorted(str(s.get("machine_id")) for s in in_failure),
        "predictions": len(predictions),
        "high_risk_predictions": len(high_risk),
        "thresholds": {
            "temperature_avg_c": 85.0,
            "vibration_mm_s": 7.0,
            "pressure_low_bar": 3.2,
            "watermark_minutes": 10,
            "alert_window_minutes": 5,
            "alert_slide_minutes": 1,
            "feature_window_minutes": 30,
        },
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }
    atomic_write_json(out / "alerts_summary.json", summary)
    return summary


def _open_hbase_connection(
    host: str,
    port: int,
    timeout_ms: int,
    connection_factory: Any = None,
) -> Any:
    """Open a happybase/Thrift connection (or an injected test double)."""
    if connection_factory is None:
        import happybase  # type: ignore

        connection_factory = happybase.Connection
    try:
        connection = connection_factory(host, port=int(port), timeout=int(timeout_ms))
    except TypeError:
        connection = connection_factory(host=host, port=int(port), timeout=int(timeout_ms))
    opener = getattr(connection, "open", None)
    if callable(opener):
        opener()
    return connection


def encode_hbase_payload(columns: dict[str, Any]) -> dict[bytes, bytes]:
    payload: dict[bytes, bytes] = {}
    for col, val in columns.items():
        if val is None:
            continue
        if isinstance(val, float):
            val = round(val, 4)
        payload[f"cf:{col}".encode("utf-8")] = str(val).encode("utf-8")
    return payload


def write_hbase_rows(
    host: str,
    port: int,
    table_name: str,
    rows: Iterable[tuple[str, dict[str, Any]]],
    batch_size: int = 50,
    timeout_ms: int = 5000,
    connection_factory: Any = None,
) -> bool:
    """Upsert rows into HBase via happybase/Thrift. Returns False if unavailable."""
    rows = list(rows)
    if not rows:
        return True
    connection = None
    try:
        connection = _open_hbase_connection(
            host, port, timeout_ms=timeout_ms, connection_factory=connection_factory
        )
        table = connection.table(table_name)
        with table.batch(batch_size=batch_size) as batch:
            for key, columns in rows:
                batch.put(str(key).encode("utf-8"), encode_hbase_payload(columns))
        return True
    except Exception as exc:  # pragma: no cover - depends on live HBase
        print(f"[hbase] écriture ignorée ({table_name}): {exc}", flush=True)
        return False
    finally:
        closer = getattr(connection, "close", None)
        if callable(closer):
            try:
                closer()
            except Exception:  # noqa: BLE001 - ignore close failures
                pass


def build_alert_record(row: dict) -> dict:
    start_ms = _to_ms(row["window_start"])
    end_ms = _to_ms(row["window_end"])
    triggered = []
    avg_t = float(row.get("avg_temperature") or 0)
    avg_v = float(row.get("avg_vibration") or 0)
    max_v = float(row.get("max_vibration") or 0)
    avg_p = float(row.get("avg_pression") or 0)
    max_panne = int(row.get("max_panne") or 0)
    if avg_t > 85.0:
        triggered.append(f"Température moyenne {avg_t:.1f} °C > 85 °C")
    if max_v > 7.0 or avg_v > 7.0:
        triggered.append(f"Vibration {max(max_v, avg_v):.2f} mm/s > 7 mm/s")
    if avg_p < 3.2:
        triggered.append(f"Pression moyenne {avg_p:.2f} bar < 3,2 bar")
    if not triggered:
        triggered.append("Fenêtre au-dessus des seuils")
    severe = (
        max_panne == 1
        or avg_t > 95.0
        or max_v > 9.5
        or avg_p < 2.5
    )
    return {
        "key": f"{row['machine_id']}#{reverse_ts_ms(end_ms)}",
        "machine_id": row["machine_id"],
        "window_start": iso_from_value(row["window_start"]),
        "window_end": iso_from_value(row["window_end"]),
        "alert_time": iso_from_value(row["window_end"]),
        "severity": "critique" if severe else "avertissement",
        "alert_type": " | ".join(triggered),
        "message": " ; ".join(triggered),
        "avg_temperature": round(avg_t, 2),
        "max_temperature": round(float(row.get("max_temperature") or 0), 2),
        "avg_vibration": round(avg_v, 3),
        "max_vibration": round(max_v, 3),
        "avg_pression": round(avg_p, 3),
        "min_pression": round(float(row.get("min_pression") or 0), 3),
        "max_panne": max_panne,
        "count": int(row.get("count") or 0),
        "source": "spark-structured-streaming",
        "window_start_ms": start_ms,
        "window_end_ms": end_ms,
    }

def state_hbase_row(state: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Build (row_key, columns) for the machine_state table."""
    epoch_ms = _to_ms(state.get("event_time") or state.get("updated_at") or 0)
    key = hbase_row_key(str(state["machine_id"]), epoch_ms)
    return key, {
        "event_time": iso_from_value(state.get("event_time", "")),
        "temperature": round(float(state.get("temperature") or 0.0), 3),
        "vibration": round(float(state.get("vibration") or 0.0), 3),
        "pression": round(float(state.get("pression") or 0.0), 3),
        "panne": int(state.get("panne") or 0),
    }


def alert_hbase_row(alert: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Build (row_key, columns) for the alerts table."""
    key = str(alert.get("key") or hbase_row_key(
        str(alert["machine_id"]), _to_ms(alert.get("window_end") or alert.get("alert_time") or 0)
    ))
    columns = {
        "machine_id": alert.get("machine_id"),
        "window_start": alert.get("window_start"),
        "window_end": alert.get("window_end"),
        "alert_time": alert.get("alert_time"),
        "severity": alert.get("severity"),
        "alert_type": alert.get("alert_type"),
        "message": alert.get("message"),
        "avg_temperature": alert.get("avg_temperature"),
        "max_temperature": alert.get("max_temperature"),
        "avg_vibration": alert.get("avg_vibration"),
        "max_vibration": alert.get("max_vibration"),
        "avg_pression": alert.get("avg_pression"),
        "min_pression": alert.get("min_pression"),
        "max_panne": alert.get("max_panne"),
        "count": alert.get("count"),
        "source": alert.get("source"),
    }
    return key, columns


def prediction_hbase_row(prediction: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Build (row_key, columns) for the predictions table."""
    key = str(prediction.get("key") or hbase_row_key(
        str(prediction["machine_id"]),
        _to_ms(prediction.get("window_end") or prediction.get("window_start") or 0),
    ))
    columns = {
        "machine_id": prediction.get("machine_id"),
        "window_start": prediction.get("window_start"),
        "window_end": prediction.get("window_end"),
        "probability": prediction.get("probability"),
        "prediction": prediction.get("prediction"),
        "risk_level": prediction.get("risk_level"),
        "actual_label": prediction.get("actual_label"),
        "count": prediction.get("count"),
    }
    return key, columns


def persist_stream_batch(
    output_dir: str,
    alerts: list[dict[str, Any]] | None = None,
    states: list[dict[str, Any]] | None = None,
    predictions: list[dict[str, Any]] | None = None,
    hbase_host: str = "hbase",
    hbase_port: int = 9090,
    use_hbase: bool = True,
    tables: dict[str, str] | None = None,
    connection_factory: Any = None,
    timeout_ms: int = 5000,
    batch_size: int = 50,
) -> dict[str, Any]:
    """Persist streaming outputs to HBase (when enabled) and JSON fallbacks.

    JSON fallbacks are always written so the FastAPI service keeps working if
    HBase/Thrift is temporarily unavailable. Returns per-table status.
    """
    mapping = {"alerts": "alerts", "state": "machine_state", "predictions": "predictions"}
    if tables:
        mapping.update(tables)
    alerts = list(alerts or [])
    states = list(states or [])
    predictions = list(predictions or [])
    result: dict[str, Any] = {
        "alerts": {"count": len(alerts), "hbase": None},
        "state": {"count": len(states), "hbase": None},
        "predictions": {"count": len(predictions), "hbase": None},
    }
    if alerts:
        upsert_alerts(output_dir, alerts)
        if use_hbase:
            result["alerts"]["hbase"] = write_hbase_rows(
                hbase_host, hbase_port, mapping["alerts"],
                [alert_hbase_row(a) for a in alerts],
                batch_size=batch_size, timeout_ms=timeout_ms,
                connection_factory=connection_factory,
            )
    if states:
        update_live_state(output_dir, states)
        if use_hbase:
            result["state"]["hbase"] = write_hbase_rows(
                hbase_host, hbase_port, mapping["state"],
                [state_hbase_row(s) for s in states],
                batch_size=batch_size, timeout_ms=timeout_ms,
                connection_factory=connection_factory,
            )
    if predictions:
        upsert_predictions(output_dir, predictions)
        if use_hbase:
            result["predictions"]["hbase"] = write_hbase_rows(
                hbase_host, hbase_port, mapping["predictions"],
                [prediction_hbase_row(p) for p in predictions],
                batch_size=batch_size, timeout_ms=timeout_ms,
                connection_factory=connection_factory,
            )
    result["ok"] = all(
        (not use_hbase) or (item["hbase"] in (None, True))
        for item in (result["alerts"], result["state"], result["predictions"])
    )
    return result
