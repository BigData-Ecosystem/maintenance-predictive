"""Data contracts, row validation and artifact manifests for the platform.

Pure-Python (no Spark/Pandas) so the same checks run on a laptop, on the
Docker host and inside lightweight CI jobs.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping

SCHEMA = ["machine_id", "event_time", "temperature", "vibration", "pression", "panne"]
COLUMN_TYPES = {
    "machine_id": "string",
    "event_time": "timestamp(yyyy-MM-dd HH:mm:ss)",
    "temperature": "double",
    "vibration": "double",
    "pression": "double",
    "panne": "int(0|1)",
}
BOUNDS: dict[str, tuple[float, float]] = {
    "temperature": (-20.0, 200.0),
    "vibration": (0.0, 100.0),
    "pression": (0.0, 20.0),
}
MACHINE_ID_RE = re.compile(r"^M[0-9]+$")
EVENT_TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
RAW_FILE_GLOB = "raw_*.csv"

# Lightweight artifact contracts used by the API and the stage orchestrator.
ARTIFACT_CONTRACTS: dict[str, dict[str, Any]] = {
    "generator_summary.json": {
        "producer": "generator/generate.py",
        "required_keys": ["machines", "days", "interval_seconds", "rows_total", "files"],
    },
    "ingest_manifest.json": {
        "producer": "tools/ingest.py",
        "required_keys": ["schema", "hdfs_dir", "files", "summary"],
    },
    "cleaning_summary.json": {
        "producer": "Pig clean.pig / MapReduce local pipeline",
        "required_keys": ["raw_rows", "valid_rows", "clean_rows", "duplicates_removed"],
    },
    "batch_summary.json": {
        "producer": "MapReduce Hadoop Streaming",
        "required_keys": ["cleaning", "total_machine_days", "machines", "days", "panne_count"],
    },
    "quality_audit.json": {
        "producer": "generator/quality_audit.py",
        "required_keys": ["totals", "checks", "valid"],
    },
    "warehouse_summary.json": {
        "producer": "warehouse/build_warehouse.py",
        "required_keys": ["totals", "tables", "partitions", "queries", "storage"],
    },
    "warehouse_validation.json": {
        "producer": "warehouse/validate.py",
        "required_keys": ["valid", "checks", "summary"],
    },
    "model_metrics.json": {
        "producer": "ml/spark_ml.py",
        "required_keys": ["dataset", "label", "params", "metrics", "thresholds", "feature_importance"],
    },
    "predictions.json": {
        "producer": "ml/spark_ml.py",
        "required_keys": [],
    },
    "benchmark.json": {
        "producer": "warehouse/benchmark.py",
        "required_keys": ["dataset", "runs", "formats", "checksums", "consistent_results"],
    },
    "alerts_summary.json": {
        "producer": "streaming/hbase_writer.py",
        "required_keys": ["total_alerts", "critical_alerts", "live_machines"],
    },
    "stream_predictions.json": {
        "producer": "streaming/spark_streaming.py",
        "required_keys": [],
    },
}


class ContractError(ValueError):
    """Raised when an artifact or row violates a declared contract."""


def expected_raw_rows(machines: int, days: int, interval_seconds: int) -> int:
    """Base rows produced by the generator before duplicate injection."""
    if machines <= 0 or days <= 0 or interval_seconds <= 0:
        raise ContractError("machines, days and interval_seconds must be positive")
    return int(machines) * int(days) * int(86400 // int(interval_seconds))


def validate_schema_names(names: Iterable[str]) -> list[str]:
    observed = [str(n).strip() for n in names]
    issues: list[str] = []
    if observed != SCHEMA:
        issues.append(f"schema mismatch: expected {SCHEMA}, got {observed}")
    return issues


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


def parse_event_time(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.strftime(EVENT_TIME_FORMAT)
    text = str(value).strip()
    if len(text) < 19:
        return None
    try:
        parsed = datetime.strptime(text[:19], EVENT_TIME_FORMAT)
    except ValueError:
        return None
    return parsed.strftime(EVENT_TIME_FORMAT)


def _parse_int_flag(value: Any) -> int | None:
    num = _finite_float(value)
    if num is None or num not in (0.0, 1.0):
        return None
    return int(num)


def validate_row(row: Mapping[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
    """Validate one measurement row against the raw/clean data contract."""
    issues: list[str] = []
    if not isinstance(row, Mapping):
        return None, ["row is not a mapping"]
    extra = sorted(set(row.keys()) - set(SCHEMA))
    missing = [c for c in SCHEMA if c not in row]
    if missing:
        issues.append(f"missing columns: {missing}")
    if extra:
        issues.append(f"unexpected columns: {extra}")

    machine_id = str(row.get("machine_id") or "").strip()
    if not MACHINE_ID_RE.match(machine_id):
        issues.append(f"invalid machine_id: {row.get('machine_id')!r}")
    event_time = parse_event_time(row.get("event_time"))
    if event_time is None:
        issues.append(f"invalid event_time: {row.get('event_time')!r}")

    values: dict[str, float] = {}
    for col, (low, high) in BOUNDS.items():
        num = _finite_float(row.get(col))
        if num is None:
            issues.append(f"{col} missing or non-numeric")
        elif num < low or num > high:
            issues.append(f"{col}={num} outside [{low}, {high}]")
        else:
            values[col] = num

    panne = _parse_int_flag(row.get("panne"))
    if panne is None:
        issues.append(f"panne must be 0 or 1, got {row.get('panne')!r}")

    if issues:
        return None, issues
    return {
        "machine_id": machine_id,
        "event_time": event_time,
        "temperature": values["temperature"],
        "vibration": values["vibration"],
        "pression": values["pression"],
        "panne": int(panne),
    }, []


def validate_raw_row(row: Mapping[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
    return validate_row(row)


def validate_clean_row(row: Mapping[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
    return validate_row(row)


def file_sha256(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def bytes_sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def iter_csv_rows(path: Path) -> Iterable[dict[str, Any]]:
    """Yield rows as dicts, accepting files with or without a CSV header."""
    with Path(path).open("r", encoding="utf-8", errors="replace", newline="") as fh:
        reader = csv.reader(fh)
        for raw in reader:
            if not raw or not any(cell.strip() for cell in raw):
                continue
            if raw[0].strip() == "machine_id":
                if len(raw) != len(SCHEMA) and raw[:len(SCHEMA)] != SCHEMA:
                    # still treat a header-looking row as header, contract checks schema separately
                    pass
                continue
            padded = list(raw[: len(SCHEMA)]) + [""] * max(0, len(SCHEMA) - len(raw))
            yield {col: padded[i] for i, col in enumerate(SCHEMA)}


def fingerprint_csv(path: Path, validate: bool = True) -> dict[str, Any]:
    """Fingerprint a CSV file: SHA-256, bytes, row count and quality counts."""
    p = Path(path)
    row_count = 0
    valid_rows = 0
    invalid_rows = 0
    failure_rows = 0
    machines: set[str] = set()
    dates: set[str] = set()
    if validate:
        for row in iter_csv_rows(p):
            row_count += 1
            clean, _ = validate_row(row)
            if clean is None:
                invalid_rows += 1
                continue
            valid_rows += 1
            failure_rows += clean["panne"]
            machines.add(clean["machine_id"])
            dates.add(clean["event_time"][:10])
    else:
        with p.open("rb") as fh:
            first = True
            for line in fh:
                if not line.strip():
                    continue
                if first and line.startswith(b"machine_id,"):
                    first = False
                    continue
                first = False
                row_count += 1
        valid_rows = row_count
    return {
        "name": p.name,
        "bytes": int(p.stat().st_size),
        "rows": int(row_count),
        "valid_rows": int(valid_rows),
        "invalid_rows": int(invalid_rows),
        "failure_rows": int(failure_rows),
        "machines": int(len(machines)),
        "dates": sorted(dates),
        "sha256": file_sha256(p),
    }


def summarize_files(files: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "files": len(files),
        "bytes": int(sum(f.get("bytes", 0) for f in files)),
        "rows": int(sum(f.get("rows", 0) for f in files)),
        "valid_rows": int(sum(f.get("valid_rows", 0) for f in files)),
        "invalid_rows": int(sum(f.get("invalid_rows", 0) for f in files)),
        "failure_rows": int(sum(f.get("failure_rows", 0) for f in files)),
        "machines": int(max((f.get("machines", 0) for f in files), default=0)),
    }


def validate_manifest_shape(manifest: Mapping[str, Any]) -> list[str]:
    issues: list[str] = []
    if not isinstance(manifest, Mapping):
        return ["manifest is not an object"]
    if manifest.get("schema") != SCHEMA:
        issues.append("manifest schema does not match the data contract")
    if not manifest.get("hdfs_dir"):
        issues.append("hdfs_dir is missing")
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        issues.append("manifest files must be a non-empty list")
        return issues
    for idx, item in enumerate(files):
        if not isinstance(item, Mapping):
            issues.append(f"files[{idx}] is not an object")
            continue
        for key in ("name", "bytes", "rows", "sha256", "target"):
            if key not in item:
                issues.append(f"files[{idx}] missing {key}")
        sha = str(item.get("sha256", ""))
        if len(sha) != 64 or any(ch not in "0123456789abcdef" for ch in sha):
            issues.append(f"files[{idx}] has invalid sha256")
        if int(item.get("bytes", 0)) <= 0:
            issues.append(f"files[{idx}] is empty")
    summary = manifest.get("summary")
    if not isinstance(summary, Mapping):
        issues.append("manifest summary is missing")
    elif files and isinstance(files, list):
        try:
            if int(summary.get("rows", -1)) != sum(int(f.get("rows", 0)) for f in files):
                issues.append("manifest summary rows do not match files")
            if int(summary.get("bytes", -1)) != sum(int(f.get("bytes", 0)) for f in files):
                issues.append("manifest summary bytes do not match files")
        except (TypeError, ValueError):
            issues.append("manifest summary values are not numeric")
    return issues


def validate_artifact(name: str, payload: Any) -> list[str]:
    """Check a JSON artifact's declared required keys."""
    spec = ARTIFACT_CONTRACTS.get(name)
    if spec is None:
        return [f"unknown artifact contract: {name}"]
    issues: list[str] = []
    if isinstance(payload, list):
        return issues
    if not isinstance(payload, Mapping):
        return [f"{name}: expected a JSON object"]
    for key in spec.get("required_keys", []):
        if key not in payload:
            issues.append(f"{name}: missing required key {key!r}")
    return issues


def validate_artifact_file(name: str, path: Path) -> tuple[bool, list[str]]:
    if not Path(path).exists():
        return False, [f"{name}: file not found at {path}"]
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return False, [f"{name}: invalid JSON ({exc})"]
    issues = validate_artifact(name, payload)
    return not issues, issues


def write_json_atomic(path: Path, payload: Any) -> None:
    import os
    import tempfile

    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=p.name + ".", suffix=".tmp", dir=str(p.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, ensure_ascii=False, default=str)
        os.chmod(tmp, 0o644)
        os.replace(tmp, p)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass
