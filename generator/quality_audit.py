#!/usr/bin/env python3
"""Audit de qualité des données générées (V1 peer slice of Naoufal).

The audit reconciles the generator summary (``generator_summary.json``) with
the generated CSV files and produces one stable JSON report consumed by the
``/api/quality`` endpoint:

  * summary checks: schema, files/rows, expected volume, failure counts,
    calibration status and per-file digests (when present);
  * raw-data checks: header, machine ids, timestamps, value bounds,
    duplicates, missing cells, failure labels and per-file row counts;
  * optional distributed audit with PySpark for the full ~12M-row dataset.

Pure-Python local audit uses streaming CSV parsing (no pandas/Spark required)
so the module and the API report logic can be imported and tested anywhere.
PySpark is imported lazily only for the Spark engine.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import re
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping

SCHEMA = ["machine_id", "event_time", "temperature", "vibration", "pression", "panne"]
SENSORS = ("temperature", "vibration", "pression")
BOUNDS = {
    "temperature": (-20.0, 200.0),
    "vibration": (0.0, 100.0),
    "pression": (0.0, 20.0),
}
MACHINE_ID_RE = re.compile(r"^M[0-9]+$")
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
QUALITY_SCHEMA = "maintenance-predictive.quality-audit/v1"
REPORT_SCHEMA = "maintenance-predictive.quality-report/v1"


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    return out if math.isfinite(out) else default


def normalize_summary(summary: Any) -> dict[str, Any]:
    """Normalize a generator summary (new or legacy formats)."""
    if not isinstance(summary, dict) or not summary:
        return {}
    files = summary.get("files") if isinstance(summary.get("files"), dict) else {}
    normalized_files: dict[str, dict[str, Any]] = {}
    for name, info in files.items():
        if not isinstance(info, dict):
            continue
        item = {
            "rows_including_duplicates": _to_int(info.get("rows_including_duplicates")),
            "bytes": _to_int(info.get("bytes")),
            "date": str(info.get("date", "")),
        }
        if info.get("sha256"):
            item["sha256"] = str(info["sha256"])
        if "failure_rows" in info:
            item["failure_rows"] = _to_int(info.get("failure_rows"))
        normalized_files[str(name)] = item
    calibration = summary.get("calibration")
    return {
        "mode": str(summary.get("mode", "")),
        "schema": [str(c) for c in (summary.get("schema") or [])],
        "source_dataset": str(summary.get("source_dataset", "")),
        "machines": _to_int(summary.get("machines")),
        "days": _to_int(summary.get("days")),
        "interval_seconds": _to_int(summary.get("interval_seconds")),
        "start_time": str(summary.get("start_time", "")),
        "expected_base_rows": _to_int(summary.get("expected_base_rows")),
        "rows_total": _to_int(summary.get("rows_total")),
        "target_full_rows": _to_int(summary.get("target_full_rows")),
        "failure_events": _to_int(summary.get("failure_events")),
        "positive_panne_rows": _to_int(summary.get("positive_panne_rows")),
        "duplicates_injected": _to_int(summary.get("duplicates_injected")),
        "missing_cells_injected": _to_int(summary.get("missing_cells_injected")),
        "duplicate_rate": _to_float(summary.get("duplicate_rate")),
        "missing_rate": _to_float(summary.get("missing_rate")),
        "failure_rate_per_machine_day": _to_float(summary.get("failure_rate_per_machine_day")),
        "ensure_failures": bool(summary.get("ensure_failures")),
        "seed": summary.get("seed"),
        "generation_seconds": _to_float(summary.get("generation_seconds")),
        "files": normalized_files,
        "calibration_present": isinstance(calibration, dict) and bool(calibration),
        "calibration_calibrated": bool(calibration.get("calibrated")) if isinstance(calibration, dict) else False,
        "has_calibration": "calibration" in summary,
        "has_file_sha256": any(bool(v.get("sha256")) for v in normalized_files.values()),
    }


def file_identities(raw_dir: str | Path) -> list[dict[str, Any]]:
    """Compute bytes, sha256, header validity and row count for every CSV."""
    out: list[dict[str, Any]] = []
    base = Path(raw_dir)
    if not base.exists():
        return out
    for path in sorted(base.glob("*.csv")):
        if not path.is_file():
            continue
        digest = hashlib.sha256()
        newline_count = 0
        header_ok = False
        header: list[str] = []
        with path.open("rb") as fh:
            first = fh.readline()
            try:
                header = first.decode("utf-8-sig").strip().split(",")
            except UnicodeDecodeError:
                header = []
            header_ok = header == SCHEMA
            digest.update(first)
            newline_count += first.count(b"\n")
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                digest.update(chunk)
                newline_count += chunk.count(b"\n")
        # Every generated row ends with a newline; tolerate a missing final newline.
        rows = newline_count - (1 if header_ok else 0)
        if rows < 0:
            rows = 0
        out.append(
            {
                "name": path.name,
                "bytes": int(path.stat().st_size),
                "sha256": digest.hexdigest(),
                "rows": int(rows),
                "header_ok": bool(header_ok),
                "columns": header,
            }
        )
    return out


def _empty_raw_totals() -> dict[str, Any]:
    return {
        "files": 0,
        "rows": 0,
        "bytes": 0,
        "duplicates": 0,
        "missing_cells": 0,
        "missing_sensor_cells": 0,
        "missing_event_time": 0,
        "missing_panne": 0,
        "invalid_machine_id": 0,
        "invalid_event_time": 0,
        "out_of_bounds": {sensor: 0 for sensor in SENSORS},
        "invalid_numeric": {sensor: 0 for sensor in SENSORS},
        "invalid_panne": 0,
        "malformed_rows": 0,
        "failure_rows": 0,
        "machines": [],
        "dates": [],
    }


def _finalize_raw_totals(totals: dict[str, Any]) -> dict[str, Any]:
    totals["out_of_bounds_total"] = sum(int(v) for v in totals["out_of_bounds"].values())
    totals["invalid_numeric_total"] = sum(int(v) for v in totals["invalid_numeric"].values())
    totals["duplicate_rate"] = (
        round(totals["duplicates"] / totals["rows"], 6) if totals["rows"] else 0.0
    )
    totals["missing_rate"] = (
        round(totals["missing_cells"] / totals["rows"], 6) if totals["rows"] else 0.0
    )
    totals["machines_count"] = len(totals["machines"])
    totals["dates_count"] = len(totals["dates"])
    return totals


def audit_local(raw_dir: str | Path) -> dict[str, Any]:
    """Streaming local audit of the generated CSV files (pure Python)."""
    totals = _empty_raw_totals()
    machines: set[str] = set()
    dates: set[str] = set()
    per_file: list[dict[str, Any]] = []
    base = Path(raw_dir)
    files = sorted(p for p in base.glob("*.csv") if p.is_file()) if base.exists() else []
    totals["files"] = len(files)

    for path in files:
        file_stats: dict[str, Any] = {
            "name": path.name,
            "rows": 0,
            "bytes": int(path.stat().st_size),
            "duplicates": 0,
            "missing_cells": 0,
            "missing_sensor_cells": 0,
            "missing_event_time": 0,
            "invalid_machine_id": 0,
            "invalid_event_time": 0,
            "out_of_bounds": {sensor: 0 for sensor in SENSORS},
            "invalid_numeric": {sensor: 0 for sensor in SENSORS},
            "invalid_panne": 0,
            "failure_rows": 0,
            "header_ok": False,
            "malformed_rows": 0,
        }
        digest = hashlib.sha256()
        with path.open("rb") as raw_fh:
            for chunk in iter(lambda: raw_fh.read(1024 * 1024), b""):
                digest.update(chunk)
        file_stats["sha256"] = digest.hexdigest()
        seen: set[bytes] = set()
        with path.open("r", encoding="utf-8-sig", newline="") as fh:
            reader = csv.reader(fh)
            try:
                header = next(reader)
            except StopIteration:
                header = []
            file_stats["header_ok"] = header == SCHEMA
            for row in reader:
                if not row:
                    continue
                file_stats["rows"] += 1
                if len(row) != len(SCHEMA):
                    file_stats["malformed_rows"] += 1
                    continue
                machine_id, event_time, temp_s, vib_s, pres_s, panne_s = row
                raw_key = "\x1f".join(row).encode("utf-8")
                row_digest = hashlib.blake2b(raw_key, digest_size=8).digest()
                if row_digest in seen:
                    file_stats["duplicates"] += 1
                else:
                    seen.add(row_digest)
                if machine_id.strip():
                    if MACHINE_ID_RE.match(machine_id.strip()):
                        machines.add(machine_id.strip())
                    else:
                        file_stats["invalid_machine_id"] += 1
                else:
                    file_stats["missing_cells"] += 1
                event_clean = event_time.strip()
                if not event_clean:
                    file_stats["missing_event_time"] += 1
                    file_stats["missing_cells"] += 1
                else:
                    try:
                        parsed = datetime.strptime(event_clean, TIME_FORMAT)
                        dates.add(parsed.strftime("%Y-%m-%d"))
                    except ValueError:
                        file_stats["invalid_event_time"] += 1
                values = (("temperature", temp_s), ("vibration", vib_s), ("pression", pres_s))
                for sensor, raw_value in values:
                    text = raw_value.strip()
                    if not text:
                        file_stats["missing_sensor_cells"] += 1
                        file_stats["missing_cells"] += 1
                        continue
                    try:
                        value = float(text)
                    except ValueError:
                        file_stats["invalid_numeric"][sensor] += 1
                        continue
                    if not math.isfinite(value):
                        file_stats["invalid_numeric"][sensor] += 1
                        continue
                    low, high = BOUNDS[sensor]
                    if value < low or value > high:
                        file_stats["out_of_bounds"][sensor] += 1
                panne_clean = panne_s.strip()
                if not panne_clean:
                    file_stats["missing_cells"] += 1
                elif panne_clean == "1":
                    file_stats["failure_rows"] += 1
                elif panne_clean != "0":
                    file_stats["invalid_panne"] += 1
        totals["rows"] += file_stats["rows"]
        totals["bytes"] += file_stats["bytes"]
        totals["duplicates"] += file_stats["duplicates"]
        totals["missing_cells"] += file_stats["missing_cells"]
        totals["missing_sensor_cells"] += file_stats["missing_sensor_cells"]
        totals["missing_event_time"] += file_stats["missing_event_time"]
        totals["invalid_machine_id"] += file_stats["invalid_machine_id"]
        totals["invalid_event_time"] += file_stats["invalid_event_time"]
        totals["invalid_panne"] += file_stats["invalid_panne"]
        totals["failure_rows"] += file_stats["failure_rows"]
        totals["malformed_rows"] += file_stats["malformed_rows"]
        for sensor in SENSORS:
            totals["out_of_bounds"][sensor] += file_stats["out_of_bounds"][sensor]
            totals["invalid_numeric"][sensor] += file_stats["invalid_numeric"][sensor]
        per_file.append(file_stats)

    totals["machines"] = sorted(machines)
    totals["dates"] = sorted(dates)
    totals = _finalize_raw_totals(totals)
    totals["engine"] = "local"
    totals["per_file"] = per_file
    return totals


def audit_spark(raw_dir: str | Path, spark: Any = None) -> dict[str, Any]:
    """PySpark audit of the raw CSV directory (lazy import, full-scale path)."""
    try:
        from pyspark.sql import SparkSession  # type: ignore
        from pyspark.sql import functions as F  # type: ignore
        from pyspark.sql.types import StringType, StructField, StructType  # type: ignore
    except Exception as exc:  # pragma: no cover - depends on Spark image
        raise RuntimeError("PySpark requis pour l'audit distribué") from exc

    owns_spark = spark is None
    if spark is None:
        spark = (
            SparkSession.builder.appName("MaintenanceQualityAudit")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    schema = StructType([StructField(name, StringType(), True) for name in SCHEMA])
    df = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("emptyValue", "")
        .schema(schema)
        .csv(str(raw_dir))
    )
    col = F.col
    trim = lambda name: F.trim(F.coalesce(col(name), F.lit("")))  # noqa: E731
    non_empty = lambda name: trim(name) != F.lit("")  # noqa: E731
    missing = lambda name: trim(name) == F.lit("")  # noqa: E731

    exprs = [F.count(F.lit(1)).alias("rows")]
    for name in SCHEMA:
        exprs.append(F.sum(F.when(missing(name), 1).otherwise(0)).alias(f"missing__{name}"))
    exprs.extend(
        [
            F.sum(
                F.when(non_empty("machine_id") & ~trim("machine_id").rlike("^M[0-9]+$"), 1).otherwise(0)
            ).alias("invalid_machine_id"),
            F.sum(
                F.when(
                    non_empty("event_time")
                    & F.to_timestamp(trim("event_time"), "yyyy-MM-dd HH:mm:ss").isNull(),
                    1,
                ).otherwise(0)
            ).alias("invalid_event_time"),
            F.sum(
                F.when(
                    non_empty("panne") & ~trim("panne").isin("0", "1"), 1
                ).otherwise(0)
            ).alias("invalid_panne"),
            F.sum(F.when(trim("panne") == "1", 1).otherwise(0)).alias("failure_rows"),
        ]
    )
    for sensor in SENSORS:
        value = trim(sensor).cast("double")
        low, high = BOUNDS[sensor]
        exprs.extend(
            [
                F.sum(
                    F.when(
                        non_empty(sensor)
                        & (value.isNull() | F.isnan(value) | ~value.between(low, high)),
                        1,
                    ).otherwise(0)
                ).alias(f"invalid__{sensor}"),
                F.sum(
                    F.when(
                        non_empty(sensor)
                        & value.isNotNull()
                        & ~F.isnan(value)
                        & ~value.between(low, high),
                        1,
                    ).otherwise(0)
                ).alias(f"oob__{sensor}"),
            ]
        )
    agg = df.agg(*exprs).collect()[0].asDict()
    rows = int(agg.get("rows") or 0)
    unique_rows = int(df.dropDuplicates(SCHEMA).count())
    machines = sorted(
        str(r[0])
        for r in df.filter(non_empty("machine_id") & trim("machine_id").rlike("^M[0-9]+$"))
        .select(trim("machine_id").alias("machine_id"))
        .distinct()
        .collect()
    )
    dates = sorted(
        str(r[0])
        for r in df.filter(non_empty("event_time"))
        .withColumn(
            "_ts",
            F.to_timestamp(trim("event_time"), "yyyy-MM-dd HH:mm:ss"),
        )
        .filter(col("_ts").isNotNull())
        .select(F.date_format(col("_ts"), "yyyy-MM-dd").alias("dt"))
        .distinct()
        .collect()
    )
    missing_by_col = {name: int(agg.get(f"missing__{name}") or 0) for name in SCHEMA}
    totals = _empty_raw_totals()
    totals["files"] = len(list(Path(raw_dir).glob("*.csv"))) if Path(raw_dir).exists() else 0
    totals["rows"] = rows
    totals["bytes"] = (
        sum(p.stat().st_size for p in Path(raw_dir).glob("*.csv") if p.is_file())
        if Path(raw_dir).exists()
        else 0
    )
    totals["duplicates"] = max(0, rows - unique_rows)
    totals["missing_cells"] = sum(missing_by_col.values())
    totals["missing_sensor_cells"] = sum(missing_by_col.get(s, 0) for s in SENSORS)
    totals["missing_event_time"] = missing_by_col.get("event_time", 0)
    totals["missing_panne"] = missing_by_col.get("panne", 0)
    totals["invalid_machine_id"] = int(agg.get("invalid_machine_id") or 0)
    totals["invalid_event_time"] = int(agg.get("invalid_event_time") or 0)
    totals["invalid_panne"] = int(agg.get("invalid_panne") or 0)
    totals["failure_rows"] = int(agg.get("failure_rows") or 0)
    for sensor in SENSORS:
        invalid = int(agg.get(f"invalid__{sensor}") or 0)
        oob = int(agg.get(f"oob__{sensor}") or 0)
        totals["out_of_bounds"][sensor] = oob
        totals["invalid_numeric"][sensor] = max(0, invalid - oob)
    totals["machines"] = machines
    totals["dates"] = dates
    totals = _finalize_raw_totals(totals)
    totals["engine"] = "spark"
    identities = file_identities(raw_dir)
    by_name = {f["name"]: f for f in identities}
    totals["per_file"] = [
        {
            "name": f["name"],
            "rows": f["rows"],
            "bytes": f["bytes"],
            "sha256": f["sha256"],
            "header_ok": f["header_ok"],
            "malformed_rows": 0,
        }
        for f in identities
    ]
    totals["_identities_by_name"] = by_name
    if owns_spark:
        spark.stop()
    return totals


def _check(
    checks: list[dict[str, Any]],
    name: str,
    ok: bool,
    detail: str = "",
    *,
    skipped: bool = False,
) -> None:
    status = "skipped" if skipped else ("ok" if ok else "fail")
    checks.append(
        {
            "name": name,
            "ok": True if skipped else bool(ok),
            "status": status,
            "skipped": bool(skipped),
            "detail": detail,
        }
    )


def build_checks(
    summary: Any,
    raw_stats: Any = None,
    identities: list[dict[str, Any]] | None = None,
    raw_dir: str | Path | None = None,
) -> list[dict[str, Any]]:
    """Reconcile the generator summary, raw audit and file digests."""
    checks: list[dict[str, Any]] = []
    raw_summary = summary if isinstance(summary, dict) else {}
    norm = normalize_summary(raw_summary)
    files = norm.get("files", {})
    rows_total = int(norm.get("rows_total", 0))
    days = int(norm.get("days", 0))
    machines = int(norm.get("machines", 0))
    expected_rows = int(norm.get("expected_base_rows", 0))
    positive_rows = int(norm.get("positive_panne_rows", 0))
    failure_events = int(norm.get("failure_events", 0))

    _check(checks, "summary.present", bool(norm), "generator_summary.json" if norm else "résumé absent ou vide")
    if not norm:
        return checks
    _check(
        checks,
        "summary.schema",
        norm.get("schema") == SCHEMA,
        f"schema={norm.get('schema')}",
    )
    _check(checks, "summary.volume_declared", rows_total > 0 and machines > 0 and days > 0, f"rows={rows_total} machines={machines} days={days}")
    _check(
        checks,
        "summary.files_count",
        len(files) == days and len(files) >= 1,
        f"files={len(files)} days={days}",
    )
    files_rows = sum(int(f.get("rows_including_duplicates", 0)) for f in files.values())
    _check(
        checks,
        "summary.files_rows_sum",
        files_rows == rows_total,
        f"sum_files={files_rows} rows_total={rows_total}",
    )
    _check(
        checks,
        "summary.rows_at_least_expected",
        expected_rows <= 0 or rows_total >= expected_rows,
        f"rows_total={rows_total} expected_base_rows={expected_rows}",
    )
    failure_ok = 0 <= positive_rows <= rows_total and (
        (failure_events == 0 and (positive_rows > 0 or not norm.get("ensure_failures")))
        or (failure_events > 0 and positive_rows > 0)
    )
    _check(
        checks,
        "summary.failure_counts",
        failure_ok,
        f"failure_events={failure_events} positive_panne_rows={positive_rows}",
    )
    dated = {f.get("date") for f in files.values() if f.get("date")}
    if dated:
        _check(
            checks,
            "summary.files_dates",
            len(files) == days and len(dated) == days,
            f"dates={sorted(dated)} days={days}",
        )
    else:
        _check(checks, "summary.files_dates", True, "dates absentes du résumé", skipped=True)

    # Calibration: old summary snapshots without calibration are skipped, not failed.
    calibration = raw_summary.get("calibration")
    if not isinstance(calibration, dict) or not calibration:
        _check(
            checks,
            "summary.calibration",
            True,
            "calibration absente du résumé (ancien artefact) — contrôle ignoré",
            skipped=True,
        )
    else:
        calibration_rows = calibration.get("checks") if isinstance(calibration.get("checks"), list) else []
        cal_ok = bool(calibration.get("calibrated")) and all(
            bool(c.get("ok", True)) for c in calibration_rows if isinstance(c, dict)
        )
        observed = calibration.get("observed") if isinstance(calibration.get("observed"), dict) else {}
        rows_match = (
            _to_int(observed.get("rows")) == rows_total
            and _to_int(observed.get("failure_rows")) == positive_rows
        )
        _check(
            checks,
            "summary.calibration",
            cal_ok and rows_match,
            f"calibrated={calibration.get('calibrated')} rows={observed.get('rows')} failure_rows={observed.get('failure_rows')}",
        )

    # Per-file identities from the raw directory.
    by_name = {item["name"]: item for item in (identities or [])}
    if raw_dir is not None and by_name:
        bytes_errors = []
        for name, info in files.items():
            actual = by_name.get(name)
            if actual is not None and info.get("bytes"):
                if int(actual["bytes"]) != int(info["bytes"]):
                    bytes_errors.append(f"{name}:{actual['bytes']}!={info['bytes']}")
        _check(
            checks,
            "summary.file_bytes",
            not bytes_errors,
            f"écarts={bytes_errors}" if bytes_errors else f"{len(files)} fichier(s) vérifié(s)",
        )
        sha_declared = [name for name, info in files.items() if info.get("sha256")]
        if sha_declared:
            sha_errors = []
            for name in sha_declared:
                actual = by_name.get(name)
                if actual is None or actual.get("sha256") != files[name].get("sha256"):
                    sha_errors.append(name)
            _check(
                checks,
                "summary.file_sha256",
                not sha_errors,
                f"écarts={sha_errors}" if sha_errors else f"{len(sha_declared)} sha256 vérifié(s)",
            )
        else:
            _check(
                checks,
                "summary.file_sha256",
                True,
                "sha256 absents du résumé (ancien artefact) — contrôle ignoré",
                skipped=True,
            )
        row_errors = []
        for name, info in files.items():
            actual = by_name.get(name)
            if actual is None:
                row_errors.append(f"{name}:absent")
            elif int(actual["rows"]) != int(info.get("rows_including_duplicates", 0)):
                row_errors.append(f"{name}:{actual['rows']}!={info.get('rows_including_duplicates')}")
        _check(checks, "summary.file_rows", not row_errors, f"écarts={row_errors}" if row_errors else "lignes conformes")
    else:
        _check(checks, "summary.file_bytes", True, "répertoire brut non analysé", skipped=True)
        _check(checks, "summary.file_sha256", True, "répertoire brut non analysé", skipped=True)
        _check(checks, "summary.file_rows", True, "répertoire brut non analysé", skipped=True)

    # Raw audit checks.
    if not isinstance(raw_stats, dict) or not raw_stats:
        _check(checks, "raw.audit", True, "audit brut non exécuté (--no-raw)", skipped=True)
        return checks
    raw_rows = int(raw_stats.get("rows", 0))
    _check(checks, "raw.present", raw_rows > 0, f"files={raw_stats.get('files')} rows={raw_rows}")
    _check(
        checks,
        "raw.rows_match_summary",
        raw_rows == rows_total,
        f"raw_rows={raw_rows} summary_rows={rows_total}",
    )
    headers_ok = all(bool(f.get("header_ok", True)) for f in (raw_stats.get("per_file") or [])) and (
        all(bool(f.get("header_ok", True)) for f in identities) if identities else True
    )
    malformed = int(raw_stats.get("malformed_rows", 0))
    _check(checks, "raw.schema", headers_ok and malformed == 0, f"headers_ok={headers_ok} malformed_rows={malformed}")
    _check(
        checks,
        "raw.machine_ids",
        int(raw_stats.get("invalid_machine_id", 0)) == 0
        and int(raw_stats.get("machines_count", 0)) == machines
        and machines > 0,
        f"invalid={raw_stats.get('invalid_machine_id')} observed={raw_stats.get('machines_count')} expected={machines}",
    )
    missing_expected_max = max(2.0, rows_total * (norm.get("missing_rate", 0.0) / 10.0) * 2.0 + 2.0)
    _check(
        checks,
        "raw.timestamps",
        int(raw_stats.get("invalid_event_time", 0)) == 0
        and int(raw_stats.get("missing_event_time", 0)) <= missing_expected_max
        and int(raw_stats.get("dates_count", 0)) == days,
        f"invalid={raw_stats.get('invalid_event_time')} missing={raw_stats.get('missing_event_time')} dates={raw_stats.get('dates')}",
    )
    _check(
        checks,
        "raw.value_bounds",
        int(raw_stats.get("out_of_bounds_total", 0)) == 0
        and int(raw_stats.get("invalid_numeric_total", 0)) == 0,
        f"out_of_bounds={raw_stats.get('out_of_bounds')} invalid_numeric={raw_stats.get('invalid_numeric')}",
    )
    _check(
        checks,
        "raw.panne_labels",
        int(raw_stats.get("invalid_panne", 0)) == 0
        and int(raw_stats.get("failure_rows", 0)) == positive_rows,
        f"invalid_panne={raw_stats.get('invalid_panne')} failure_rows={raw_stats.get('failure_rows')} expected={positive_rows}",
    )
    duplicate_rate = _to_float(raw_stats.get("duplicate_rate"))
    expected_dup_rate = _to_float(norm.get("duplicate_rate"))
    dup_limit = max(0.02, expected_dup_rate * 3.0 + 0.005)
    injected_dups = int(norm.get("duplicates_injected", 0))
    observed_dups = int(raw_stats.get("duplicates", 0))
    dup_consistency = (
        abs(observed_dups - injected_dups) <= max(10.0, injected_dups * 0.05 + 2.0)
        if "duplicates_injected" in raw_summary
        else True
    )
    _check(
        checks,
        "raw.duplicate_rate",
        duplicate_rate <= dup_limit and dup_consistency,
        f"observed={observed_dups} ({duplicate_rate:.4f}) injected={injected_dups} limite={dup_limit:.4f}",
    )
    missing_cells = int(raw_stats.get("missing_cells", 0))
    expected_missing_ceiling = rows_total * (
        3.0 * _to_float(norm.get("missing_rate")) + _to_float(norm.get("missing_rate")) / 10.0
    )
    missing_limit = expected_missing_ceiling * 1.5 + max(10.0, rows_total * 0.002)
    injected_missing = int(norm.get("missing_cells_injected", 0))
    missing_consistency = (
        abs(missing_cells - injected_missing) <= max(10.0, injected_missing * 0.05 + 2.0)
        if "missing_cells_injected" in raw_summary
        else True
    )
    _check(
        checks,
        "raw.missing_rate",
        missing_cells <= missing_limit and missing_consistency,
        f"observed={missing_cells} injected={injected_missing} limite={missing_limit:.0f}",
    )
    return checks


def audit_generator(
    summary_path: str | Path | None = None,
    raw_dir: str | Path | None = None,
    *,
    summary: Any = None,
    engine: str = "local",
    spark: Any = None,
    run_raw: bool = True,
) -> dict[str, Any]:
    """Run the full audit and return the report stored in quality_audit.json."""
    if summary is None and summary_path is not None:
        path = Path(summary_path)
        if path.exists():
            try:
                summary = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                summary = {}
        else:
            summary = {}
    summary = summary if isinstance(summary, dict) else {}
    identities: list[dict[str, Any]] = []
    raw_stats: dict[str, Any] | None = None
    if run_raw and raw_dir is not None:
        identities = file_identities(raw_dir)
        chosen = engine
        if chosen == "auto":
            try:
                import pyspark  # noqa: F401  # type: ignore

                chosen = "spark"
            except Exception:
                chosen = "local"
        if chosen == "spark":
            raw_stats = audit_spark(raw_dir, spark=spark)
            raw_stats.pop("_identities_by_name", None)
        else:
            raw_stats = audit_local(raw_dir)
    checks = build_checks(summary, raw_stats, identities, raw_dir=raw_dir if run_raw else None)
    failed = [c for c in checks if not c["ok"]]
    issues = [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed]
    norm = normalize_summary(summary)
    doc = {
        "schema": QUALITY_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "mode": norm.get("mode", ""),
        "engine": (raw_stats or {}).get("engine", "none"),
        "valid": bool(checks) and not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks_skipped": sum(1 for c in checks if c.get("skipped")),
        "checks": checks,
        "failed": failed,
        "issues": issues,
        "summary": norm,
        "raw": raw_stats or {},
        "digests": {
            item["name"]: {
                "bytes": item["bytes"],
                "sha256": item["sha256"],
                "rows": item["rows"],
                "header_ok": item["header_ok"],
            }
            for item in identities
        },
        "sources": {
            "summary": str(summary_path) if summary_path is not None else "",
            "raw_dir": str(raw_dir) if raw_dir is not None else "",
        },
    }
    return doc


def build_quality_report(
    audit: Any,
    *,
    generator: Any = None,
    cleaning: Any = None,
    warehouse_validation: Any = None,
) -> dict[str, Any]:
    """Normalize the quality audit + cleaning + warehouse validation for the API.

    The raw artifacts are returned unchanged elsewhere by /api/quality; this
    report provides a single stable, observable quality summary.
    """
    audit_doc = audit if isinstance(audit, dict) else {}
    checks = audit_doc.get("checks") if isinstance(audit_doc.get("checks"), list) else []
    issues = audit_doc.get("issues") if isinstance(audit_doc.get("issues"), list) else []
    if not issues and audit_doc.get("valid") is False:
        issues = ["quality_audit.json invalide"]
    clean = cleaning if isinstance(cleaning, dict) else {}
    warehouse = warehouse_validation if isinstance(warehouse_validation, dict) else {}
    gen_norm = normalize_summary(generator if isinstance(generator, dict) else {})
    audit_valid = bool(audit_doc.get("valid")) if audit_doc else False
    raw_stats = audit_doc.get("raw") if isinstance(audit_doc.get("raw"), dict) else {}
    clean_summary = {
        "available": bool(clean),
        "raw_rows": _to_int(clean.get("raw_rows")),
        "valid_rows": _to_int(clean.get("valid_rows")),
        "clean_rows": _to_int(clean.get("clean_rows")),
        "duplicates_removed": _to_int(clean.get("duplicates_removed")),
        "invalid_rows": _to_int(clean.get("invalid_rows")),
        "failure_rows": _to_int(clean.get("failure_rows")),
    }
    warehouse_summary = {
        "available": bool(warehouse),
        "valid": bool(warehouse.get("valid")) if warehouse else False,
        "checks_total": _to_int(warehouse.get("checks_total")),
        "checks_passed": _to_int(warehouse.get("checks_passed")),
        "issues": list(warehouse.get("issues", [])) if isinstance(warehouse.get("issues"), list) else [],
    }
    checks_summary = {
        "total": len(checks),
        "passed": sum(1 for c in checks if isinstance(c, dict) and c.get("ok")),
        "failed": sum(1 for c in checks if isinstance(c, dict) and not c.get("ok")),
        "skipped": sum(1 for c in checks if isinstance(c, dict) and c.get("skipped")),
    }
    return {
        "schema": REPORT_SCHEMA,
        "available": bool(audit_doc),
        "valid": bool(audit_doc) and audit_valid,
        "generated_at": str(audit_doc.get("generated_at", "")),
        "mode": str(audit_doc.get("mode") or gen_norm.get("mode", "")),
        "engine": str(audit_doc.get("engine", "")),
        "checks_total": checks_summary["total"],
        "checks_passed": checks_summary["passed"],
        "checks_failed": checks_summary["failed"],
        "checks_skipped": checks_summary["skipped"],
        "checks": checks,
        "issues": [str(issue) for issue in issues],
        "generator": {
            "mode": gen_norm.get("mode", ""),
            "machines": gen_norm.get("machines", 0),
            "days": gen_norm.get("days", 0),
            "interval_seconds": gen_norm.get("interval_seconds", 0),
            "rows_total": gen_norm.get("rows_total", 0),
            "expected_base_rows": gen_norm.get("expected_base_rows", 0),
            "positive_panne_rows": gen_norm.get("positive_panne_rows", 0),
            "failure_events": gen_norm.get("failure_events", 0),
            "duplicates_injected": gen_norm.get("duplicates_injected", 0),
            "missing_cells_injected": gen_norm.get("missing_cells_injected", 0),
            "calibration_calibrated": gen_norm.get("calibration_calibrated", False),
        },
        "raw": {
            "rows": _to_int(raw_stats.get("rows", 0)),
            "files": _to_int(raw_stats.get("files", 0)),
            "machines": _to_int(raw_stats.get("machines_count", 0)),
            "dates": _to_int(raw_stats.get("dates_count", 0)),
            "duplicate_rate": _to_float(raw_stats.get("duplicate_rate")),
            "missing_rate": _to_float(raw_stats.get("missing_rate")),
            "failure_rows": _to_int(raw_stats.get("failure_rows", 0)),
            "out_of_bounds_total": _to_int(raw_stats.get("out_of_bounds_total", 0)),
            "invalid_numeric_total": _to_int(raw_stats.get("invalid_numeric_total", 0)),
        },
        "cleaning": clean_summary,
        "warehouse_validation": warehouse_summary,
        "digests": audit_doc.get("digests") if isinstance(audit_doc.get("digests"), dict) else {},
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Audit de qualité des données générées")
    p.add_argument("--input", "--raw-dir", dest="input", default="data/raw", help="répertoire CSV brut")
    p.add_argument("--summary", default="data/artifacts/generator_summary.json")
    p.add_argument("--output", default="data/artifacts/quality_audit.json")
    p.add_argument("--engine", choices=("local", "spark", "auto"), default="local")
    p.add_argument("--no-raw", action="store_true", help="ne pas relire les CSV bruts")
    p.add_argument("--log-level", default="WARN")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = None
    if args.engine in ("spark", "auto"):
        try:
            from pyspark.sql import SparkSession  # type: ignore
        except Exception:
            if args.engine == "spark":
                print("[quality-audit] PySpark indisponible", file=sys.stderr)
                return 2
        else:
            if args.engine == "spark":
                spark = (
                    SparkSession.builder.appName("MaintenanceQualityAudit")
                    .config("spark.sql.shuffle.partitions", "4")
                    .config("spark.sql.session.timeZone", "UTC")
                    .config("spark.ui.enabled", "false")
                    .getOrCreate()
                )
                spark.sparkContext.setLogLevel(args.log_level)
    try:
        report = audit_generator(
            args.summary,
            args.input,
            engine=args.engine,
            spark=spark,
            run_raw=not args.no_raw,
        )
    finally:
        if spark is not None:
            spark.stop()
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    status = "OK" if report["valid"] else "ÉCHEC"
    print(
        f"[quality-audit] {status} — {report['checks_passed']}/{report['checks_total']} contrôles "
        f"({report['checks_skipped']} ignoré(s)) · {report['summary'].get('rows_total', 0):,} lignes "
        f"→ {out}",
        flush=True,
    )
    for issue in report["issues"]:
        print(f"[quality-audit]   - {issue}", file=sys.stderr)
    return 0 if report["valid"] else 3


if __name__ == "__main__":
    raise SystemExit(main())
