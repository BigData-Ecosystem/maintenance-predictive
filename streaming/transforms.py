"""Pure-Python streaming transforms: parse, watermark, dedup, alerts, features.

This module is the deterministic, Spark-free reference implementation of the
Structured Streaming logic in ``spark_streaming.py``.  It mirrors:

  * CSV/schema parsing and validation (machine ids, timestamps, sensor bounds)
  * event-time watermark (10 min default) and (machine_id, event_time) dedup
  * 5-minute sliding alert windows (slide 1 min) with the alert thresholds
  * 30-minute sliding feature windows (slide 1 min), population stddev_pop,
    max and max-min range for the 12 model features

It makes windowing and late-event behaviour testable without a Spark cluster.
"""
from __future__ import annotations

import csv
import io
import math
import re
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

SCHEMA = ["machine_id", "event_time", "temperature", "vibration", "pression", "panne"]
SENSORS = ("temperature", "vibration", "pression")
STATS = ("mean", "std", "max", "range")
FEATURE_COLS = [f"{sensor}_{stat}_30m" for sensor in SENSORS for stat in STATS]
BOUNDS: dict[str, tuple[float, float]] = {
    "temperature": (-20.0, 200.0),
    "vibration": (0.0, 100.0),
    "pression": (0.0, 20.0),
}
MACHINE_ID_RE = re.compile(r"^M[0-9]+$")
DEFAULT_THRESHOLDS = {
    "temperature_avg_c": 85.0,
    "vibration_mm_s": 7.0,
    "pressure_low_bar": 3.2,
    "critical_temperature_c": 95.0,
    "critical_vibration_mm_s": 9.5,
    "critical_pressure_bar": 2.5,
}
ISO_FMT = "%Y-%m-%d %H:%M:%S"


def parse_event_ms(value: Any) -> int | None:
    """Parse ``yyyy-MM-dd HH:mm:ss`` (UTC) into epoch milliseconds."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    if len(text) < 19:
        return None
    try:
        dt = datetime.strptime(text[:19], ISO_FMT).replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    return int(dt.timestamp() * 1000)


def iso_from_ms(ms: int) -> str:
    return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc).strftime(ISO_FMT)


def _finite_float(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def parse_row(raw: Any) -> dict[str, Any] | None:
    """Validate and normalize one row (mapping or CSV line).  None if invalid."""
    if isinstance(raw, Mapping):
        source = raw
    elif isinstance(raw, str):
        try:
            values = next(csv.reader(io.StringIO(raw)))
        except (csv.Error, StopIteration):
            return None
        if len(values) != len(SCHEMA):
            return None
        source = dict(zip(SCHEMA, values))
    else:
        return None
    machine_id = str(source.get("machine_id") or "").strip()
    if not MACHINE_ID_RE.match(machine_id):
        return None
    event_ms = parse_event_ms(source.get("event_time"))
    if event_ms is None:
        return None
    out: dict[str, Any] = {
        "machine_id": machine_id,
        "event_time": iso_from_ms(event_ms),
        "event_ms": event_ms,
        "dt": iso_from_ms(event_ms)[:10],
    }
    for sensor, (low, high) in BOUNDS.items():
        num = _finite_float(source.get(sensor))
        if num is None or num < low or num > high:
            return None
        out[sensor] = num
    panne_raw = _finite_float(source.get("panne"))
    if panne_raw not in (0.0, 1.0):
        return None
    out["panne"] = int(panne_raw)
    return out


def parse_rows(rows: Iterable[Any]) -> tuple[list[dict[str, Any]], int]:
    valid: list[dict[str, Any]] = []
    invalid = 0
    for raw in rows:
        parsed = parse_row(raw)
        if parsed is None:
            invalid += 1
        else:
            valid.append(parsed)
    return valid, invalid


def _window_starts(event_ms: int, window_ms: int, slide_ms: int) -> list[int]:
    """All sliding windows ``[start, start + window)`` containing ``event_ms``."""
    if window_ms <= 0 or slide_ms <= 0:
        raise ValueError("window and slide must be positive")
    if slide_ms > window_ms:
        raise ValueError("slide must not exceed window")
    last_start = (int(event_ms) // slide_ms) * slide_ms
    count = max(1, int(window_ms // slide_ms))
    return [last_start - k * slide_ms for k in range(count)]


def alert_windows(
    rows: Iterable[Mapping[str, Any]],
    window_minutes: int = 5,
    slide_minutes: int = 1,
    thresholds: Mapping[str, float] | None = None,
    only_triggered: bool = True,
) -> list[dict[str, Any]]:
    """Aggregate already-validated rows into sliding alert windows.

    The alert condition matches the Spark job:
      avg_temperature > 85 OR max_vibration > 7 OR avg_vibration > 7
      OR avg_pression < 3.2
    """
    th = dict(DEFAULT_THRESHOLDS)
    if thresholds:
        th.update({str(k): float(v) for k, v in thresholds.items()})
    window_ms = int(window_minutes) * 60_000
    slide_ms = int(slide_minutes) * 60_000
    acc: dict[tuple[str, int], dict[str, Any]] = {}
    for row in rows:
        machine_id = str(row.get("machine_id"))
        event_ms = int(row["event_ms"]) if "event_ms" in row else parse_event_ms(row.get("event_time"))
        if event_ms is None:
            continue
        temp = _finite_float(row.get("temperature"))
        vib = _finite_float(row.get("vibration"))
        pres = _finite_float(row.get("pression"))
        panne = _finite_float(row.get("panne", 0)) or 0.0
        if temp is None or vib is None or pres is None:
            continue
        for start in _window_starts(event_ms, window_ms, slide_ms):
            item = acc.setdefault(
                (machine_id, start),
                {
                    "machine_id": machine_id,
                    "start_ms": start,
                    "count": 0,
                    "temp_sum": 0.0, "temp_max": float("-inf"),
                    "vib_sum": 0.0, "vib_max": float("-inf"),
                    "pres_sum": 0.0, "pres_min": float("inf"),
                    "max_panne": 0,
                },
            )
            item["count"] += 1
            item["temp_sum"] += temp
            item["temp_max"] = max(item["temp_max"], temp)
            item["vib_sum"] += vib
            item["vib_max"] = max(item["vib_max"], vib)
            item["pres_sum"] += pres
            item["pres_min"] = min(item["pres_min"], pres)
            item["max_panne"] = max(item["max_panne"], int(panne))

    output: list[dict[str, Any]] = []
    for (machine_id, start), item in sorted(acc.items(), key=lambda kv: (kv[0][0], kv[0][1])):
        n = item["count"]
        avg_t = item["temp_sum"] / n
        avg_v = item["vib_sum"] / n
        avg_p = item["pres_sum"] / n
        triggered: list[str] = []
        if avg_t > th["temperature_avg_c"]:
            triggered.append(f"Température moyenne {avg_t:.1f} °C > {th['temperature_avg_c']:g} °C")
        if item["vib_max"] > th["vibration_mm_s"] or avg_v > th["vibration_mm_s"]:
            triggered.append(
                f"Vibration {max(item['vib_max'], avg_v):.2f} mm/s > {th['vibration_mm_s']:g} mm/s"
            )
        if avg_p < th["pressure_low_bar"]:
            triggered.append(f"Pression moyenne {avg_p:.2f} bar < {str(th['pressure_low_bar']).replace('.', ',')} bar")
        alert = bool(triggered)
        if only_triggered and not alert:
            continue
        severe = (
            item["max_panne"] == 1
            or avg_t > th["critical_temperature_c"]
            or item["vib_max"] > th["critical_vibration_mm_s"]
            or avg_p < th["critical_pressure_bar"]
        )
        output.append(
            {
                "machine_id": machine_id,
                "window_start": iso_from_ms(start),
                "window_end": iso_from_ms(start + window_ms),
                "window_start_ms": int(start),
                "window_end_ms": int(start + window_ms),
                "avg_temperature": round(avg_t, 4),
                "max_temperature": round(item["temp_max"], 4),
                "avg_vibration": round(avg_v, 4),
                "max_vibration": round(item["vib_max"], 4),
                "avg_pression": round(avg_p, 4),
                "min_pression": round(item["pres_min"], 4),
                "max_panne": int(item["max_panne"]),
                "count": int(n),
                "alert": alert,
                "triggered": triggered,
                "message": " ; ".join(triggered),
                "severity": "critique" if severe else ("avertissement" if alert else "normal"),
            }
        )
    return output


def feature_windows(
    rows: Iterable[Mapping[str, Any]],
    window_minutes: int = 30,
    slide_minutes: int = 1,
    min_count: int = 5,
) -> list[dict[str, Any]]:
    """Compute the 12 sliding-window features expected by the Random Forest."""
    window_ms = int(window_minutes) * 60_000
    slide_ms = int(slide_minutes) * 60_000
    acc: dict[tuple[str, int], dict[str, Any]] = {}
    for row in rows:
        machine_id = str(row.get("machine_id"))
        event_ms = int(row["event_ms"]) if "event_ms" in row else parse_event_ms(row.get("event_time"))
        if event_ms is None:
            continue
        values = {}
        for sensor in SENSORS:
            val = _finite_float(row.get(sensor))
            if val is None:
                values = None
                break
            values[sensor] = val
        if values is None:
            continue
        for start in _window_starts(event_ms, window_ms, slide_ms):
            item = acc.get((machine_id, start))
            if item is None:
                item = {
                    "machine_id": machine_id,
                    "start_ms": start,
                    "count": 0,
                    **{
                        f"{sensor}_{k}": 0.0
                        for sensor in SENSORS
                        for k in ("sum", "sumsq", "min", "max")
                    },
                }
                for sensor in SENSORS:
                    item[f"{sensor}_min"] = float("inf")
                    item[f"{sensor}_max"] = float("-inf")
                acc[(machine_id, start)] = item
            item["count"] += 1
            for sensor in SENSORS:
                val = values[sensor]
                item[f"{sensor}_sum"] += val
                item[f"{sensor}_sumsq"] += val * val
                item[f"{sensor}_min"] = min(item[f"{sensor}_min"], val)
                item[f"{sensor}_max"] = max(item[f"{sensor}_max"], val)

    output: list[dict[str, Any]] = []
    for (machine_id, start), item in sorted(acc.items(), key=lambda kv: (kv[0][0], kv[0][1])):
        n = item["count"]
        if n < max(1, int(min_count)):
            continue
        record: dict[str, Any] = {
            "machine_id": machine_id,
            "window_start": iso_from_ms(start),
            "window_end": iso_from_ms(start + window_ms),
            "window_start_ms": int(start),
            "window_end_ms": int(start + window_ms),
            "count": int(n),
        }
        for sensor in SENSORS:
            mean = item[f"{sensor}_sum"] / n
            variance = max(0.0, item[f"{sensor}_sumsq"] / n - mean * mean)
            std = math.sqrt(variance)
            high = item[f"{sensor}_max"]
            low = item[f"{sensor}_min"]
            record[f"{sensor}_mean_30m"] = round(mean, 6)
            record[f"{sensor}_std_30m"] = round(std, 6)
            record[f"{sensor}_max_30m"] = round(high, 6)
            record[f"{sensor}_range_30m"] = round(high - low, 6)
        output.append(record)
    return output


class StreamTransforms:
    """Stateful parser/watermark/dedup + windowing over micro-batches."""

    def __init__(
        self,
        watermark_minutes: float = 10,
        alert_window_minutes: int = 5,
        alert_slide_minutes: int = 1,
        feature_window_minutes: int = 30,
        feature_slide_minutes: int = 1,
        min_feature_count: int = 5,
        thresholds: Mapping[str, float] | None = None,
    ) -> None:
        self.watermark_ms = int(float(watermark_minutes) * 60_000)
        self.alert_window_minutes = int(alert_window_minutes)
        self.alert_slide_minutes = int(alert_slide_minutes)
        self.feature_window_minutes = int(feature_window_minutes)
        self.feature_slide_minutes = int(feature_slide_minutes)
        self.min_feature_count = int(min_feature_count)
        self.thresholds = {**DEFAULT_THRESHOLDS, **(thresholds or {})}
        self.max_event_ms: int | None = None
        self.seen_keys: set[tuple[str, int]] = set()
        self.stats = {
            "rows_in": 0,
            "rows_valid": 0,
            "rows_accepted": 0,
            "dropped_invalid": 0,
            "dropped_late": 0,
            "dropped_duplicates": 0,
        }

    @property
    def watermark(self) -> int | None:
        if self.max_event_ms is None:
            return None
        return self.max_event_ms - self.watermark_ms

    def ingest(self, rows: Iterable[Any]) -> list[dict[str, Any]]:
        valid, invalid = parse_rows(rows)
        raw_count = len(valid) + invalid
        self.stats["rows_in"] += raw_count
        self.stats["rows_valid"] += len(valid)
        self.stats["dropped_invalid"] += invalid
        if not valid:
            return []
        batch_max = max(r["event_ms"] for r in valid)
        if self.max_event_ms is None or batch_max > self.max_event_ms:
            self.max_event_ms = batch_max
        watermark = self.max_event_ms - self.watermark_ms
        accepted: list[dict[str, Any]] = []
        for row in valid:
            if row["event_ms"] < watermark:
                self.stats["dropped_late"] += 1
                continue
            key = (row["machine_id"], row["event_ms"])
            if key in self.seen_keys:
                self.stats["dropped_duplicates"] += 1
                continue
            self.seen_keys.add(key)
            accepted.append(row)
        self.stats["rows_accepted"] += len(accepted)
        return accepted

    def alerts(self, rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
        return alert_windows(
            rows,
            window_minutes=self.alert_window_minutes,
            slide_minutes=self.alert_slide_minutes,
            thresholds=self.thresholds,
        )

    def features(self, rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
        return feature_windows(
            rows,
            window_minutes=self.feature_window_minutes,
            slide_minutes=self.feature_slide_minutes,
            min_count=self.min_feature_count,
        )

    def process(self, rows: Iterable[Any]) -> dict[str, Any]:
        accepted = self.ingest(rows)
        alerts = self.alerts(accepted)
        features = self.features(accepted)
        return {
            "rows": accepted,
            "alerts": alerts,
            "features": features,
            "stats": dict(self.stats),
            "watermark_ms": self.watermark,
            "max_event_ms": self.max_event_ms,
        }
