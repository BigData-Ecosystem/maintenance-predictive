#!/usr/bin/env python3
"""Live-stream emitter: writes small CSV files atomically, only when complete.

Files are created as `<name>.csv.tmp` then renamed to `<name>.csv` to mimic the
"fichiers déposés en continu, déplacés seulement une fois complets" mode.

A demo scenario can drive a target machine into progressive degradation then
failure so the Spark Structured Streaming job raises alerts and predictions.
Metadata includes injection counters, per-file SHA-256 digests and row counts;
``--validate-dir`` checks a produced stream (atomic files, schema, duplicates,
missing cells, late events and metadata reconciliation) and returns 0/3.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

SCHEMA = ["machine_id", "event_time", "temperature", "vibration", "pression", "panne"]
STREAM_SCHEMA = "maintenance-predictive.stream-emitter/v1"
VALIDATION_SCHEMA = "maintenance-predictive.stream-validation/v1"
SENSOR_COLUMNS = ("temperature", "vibration", "pression")
ISO_FMT = "%Y-%m-%d %H:%M:%S"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Émetteur de flux CSV en direct / validateur")
    p.add_argument("--output", default="data/stream")
    p.add_argument("--machines", type=int, default=5)
    p.add_argument("--steps", type=int, default=120)
    p.add_argument("--batch-seconds", type=float, default=0.5,
                   help="intervalle réel entre deux lots (secondes)")
    p.add_argument("--sim-step-seconds", type=int, default=10,
                   help="temps simulé entre deux lots (secondes)")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--target-machine", default="M001")
    p.add_argument("--ramp-start-step", type=int, default=10)
    p.add_argument("--failure-step", type=int, default=32)
    p.add_argument("--late-every", type=int, default=15,
                   help="injecte une mesure ancienne (retard > watermark) tous N lots")
    p.add_argument("--metadata", default="")
    p.add_argument("--validate-dir", default="",
                   help="valide un répertoire de flux CSV sans en générer (json + code 0/3)")
    p.add_argument("--validation-output", default="",
                   help="chemin du rapport JSON en mode --validate-dir")
    return p.parse_args(argv)


def file_sha256(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def atomic_write_json(path: str | Path, payload: Any) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    tmp.replace(target)


def atomic_write_csv(df: pd.DataFrame, path: Path) -> None:
    tmp = path.with_suffix(".csv.tmp")
    df.to_csv(tmp, index=False, columns=SCHEMA, float_format="%.3f")
    tmp.replace(path)


def _parse_ms(value: Any) -> int | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    for fmt in (ISO_FMT, "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
        try:
            dt = datetime.strptime(text.replace("T", " "), fmt)
            return int(dt.timestamp() * 1000)
        except ValueError:
            continue
    return None


def _finite_float(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def scan_stream(stream_dir: str | Path) -> dict[str, Any]:
    """Scan CSV files and compute counts, digests and per-file summaries."""
    base = Path(stream_dir)
    files = sorted(base.glob("*.csv")) if base.is_dir() else []
    tmp_files = sorted(p.name for p in base.glob("*.tmp")) if base.is_dir() else []
    seen: set[tuple[str, str]] = set()
    per_file: list[dict[str, Any]] = []
    machines: set[str] = set()
    min_ms: int | None = None
    max_ms: int | None = None
    max_event_seen: int | None = None
    rows_total = 0
    duplicates = 0
    missing_cells = 0
    late_events = 0
    failure_rows = 0
    schema_errors = 0
    invalid_rows = 0
    header_errors = 0
    for path in files:
        file_rows = 0
        with path.open(encoding="utf-8", newline="") as fh:
            reader = csv.reader(fh)
            try:
                header = next(reader)
            except StopIteration:
                header = []
            if header != SCHEMA:
                header_errors += 1
            for values in reader:
                if not values or not any(str(v).strip() for v in values):
                    continue
                if len(values) != len(SCHEMA):
                    schema_errors += 1
                    continue
                row = dict(zip(SCHEMA, values))
                file_rows += 1
                rows_total += 1
                mid = str(row["machine_id"]).strip()
                ts = str(row["event_time"]).strip()
                if not mid or _parse_ms(ts) is None:
                    invalid_rows += 1
                    continue
                machines.add(mid)
                event_ms = _parse_ms(ts)
                assert event_ms is not None
                min_ms = event_ms if min_ms is None else min(min_ms, event_ms)
                max_ms = event_ms if max_ms is None else max(max_ms, event_ms)
                key = (mid, ts)
                if key in seen:
                    duplicates += 1
                else:
                    seen.add(key)
                if any(_finite_float(row.get(sensor)) is None for sensor in SENSOR_COLUMNS):
                    missing_cells += 1
                if max_event_seen is not None and event_ms < max_event_seen - 10 * 60_000:
                    late_events += 1
                if max_event_seen is None or event_ms > max_event_seen:
                    max_event_seen = event_ms
                try:
                    panne = int(float(row.get("panne", 0)))
                except (TypeError, ValueError):
                    panne = 0
                if panne == 1:
                    failure_rows += 1
        per_file.append(
            {
                "name": path.name,
                "rows": file_rows,
                "bytes": path.stat().st_size,
                "sha256": file_sha256(path),
            }
        )
    return {
        "dir": str(base),
        "files": len(files),
        "rows": rows_total,
        "machines": len(machines),
        "machine_ids": sorted(machines),
        "duplicates": duplicates,
        "missing_cells": missing_cells,
        "late_events": late_events,
        "failure_rows": failure_rows,
        "schema_errors": schema_errors,
        "invalid_rows": invalid_rows,
        "header_errors": header_errors,
        "tmp_files": tmp_files,
        "min_event_ms": min_ms,
        "max_event_ms": max_ms,
        "per_file": per_file,
    }


def stream_summary(stream_dir: str | Path) -> dict[str, Any]:
    """Compact summary of a stream directory (counts + per-file digests)."""
    scan = scan_stream(stream_dir)
    return {
        "files": scan["files"],
        "rows": scan["rows"],
        "machines": scan["machines"],
        "duplicates": scan["duplicates"],
        "missing_cells": scan["missing_cells"],
        "late_events": scan["late_events"],
        "failure_rows": scan["failure_rows"],
        "tmp_files": scan["tmp_files"],
        "per_file": scan["per_file"],
    }


def _load_metadata(path: str | Path | None) -> dict[str, Any] | None:
    if not path:
        return None
    meta_path = Path(path)
    if not meta_path.exists():
        return None
    try:
        raw = json.loads(meta_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return raw if isinstance(raw, dict) else None


def validate_stream(
    stream_dir: str | Path,
    metadata_path: str | Path | None = None,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Validate a stream directory and reconcile it with emitter metadata."""
    scan = scan_stream(stream_dir)
    meta = metadata if isinstance(metadata, dict) else _load_metadata(metadata_path)
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    check("stream.dir", Path(stream_dir).is_dir(), str(stream_dir))
    check("stream.csv_files", scan["files"] > 0, f"files={scan['files']}")
    check("stream.no_tmp_files", not scan["tmp_files"], f"tmp={scan['tmp_files']}")
    check("stream.headers", scan["files"] > 0 and scan["header_errors"] == 0, f"schema={SCHEMA}")
    check("stream.rows", scan["rows"] > 0 and scan["invalid_rows"] == 0, f"rows={scan['rows']} invalid={scan['invalid_rows']}")
    check("stream.schema_values", scan["schema_errors"] == 0, f"errors={scan['schema_errors']}")
    check("stream.injections_duplicates", scan["duplicates"] > 0, f"duplicates={scan['duplicates']}")
    check("stream.injections_missing", scan["missing_cells"] > 0, f"missing_cells={scan['missing_cells']}")
    check("stream.injections_late", scan["late_events"] > 0, f"late_events={scan['late_events']}")
    check("stream.failure_rows", scan["failure_rows"] > 0, f"failure_rows={scan['failure_rows']}")

    meta_ok = isinstance(meta, dict) and bool(meta)
    if meta is not None:
        check("metadata.present", meta_ok, "metadata chargée")
        if meta_ok:
            assert meta is not None
            check("metadata.files", int(meta.get("files", -1)) == scan["files"], f"meta={meta.get('files')} disk={scan['files']}")
            check("metadata.rows", int(meta.get("rows", -1)) == scan["rows"], f"meta={meta.get('rows')} disk={scan['rows']}")
            check("metadata.machines", int(meta.get("machines", -1)) == scan["machines"], f"meta={meta.get('machines')} disk={scan['machines']}")
            check(
                "metadata.duplicates_injected",
                int(meta.get("duplicates_injected", -1)) == scan["duplicates"],
                f"meta={meta.get('duplicates_injected')} disk={scan['duplicates']}",
            )
            check(
                "metadata.missing_cells_injected",
                int(meta.get("missing_cells_injected", -1)) == scan["missing_cells"],
                f"meta={meta.get('missing_cells_injected')} disk={scan['missing_cells']}",
            )
            check(
                "metadata.late_events_injected",
                int(meta.get("late_events_injected", -1)) == scan["late_events"],
                f"meta={meta.get('late_events_injected')} disk={scan['late_events']}",
            )
            check(
                "metadata.failure_rows",
                int(meta.get("failure_rows", -1)) == scan["failure_rows"],
                f"meta={meta.get('failure_rows')} disk={scan['failure_rows']}",
            )
            detail = meta.get("files_detail") if isinstance(meta.get("files_detail"), list) else []
            by_name = {str(item.get("name")): item for item in detail if isinstance(item, dict)}
            file_errors: list[str] = []
            for item in scan["per_file"]:
                declared = by_name.get(item["name"])
                if not declared:
                    file_errors.append(f"{item['name']}:absent")
                    continue
                if int(declared.get("rows", -1)) != int(item["rows"]):
                    file_errors.append(f"{item['name']}:rows")
                if int(declared.get("bytes", -1)) != int(item["bytes"]):
                    file_errors.append(f"{item['name']}:bytes")
                if str(declared.get("sha256", "")) != item["sha256"]:
                    file_errors.append(f"{item['name']}:sha256")
            check(
                "metadata.files_detail",
                not file_errors and len(by_name) == scan["files"],
                f"écarts={file_errors}" if file_errors else f"{scan['files']} fichiers",
            )
            check(
                "metadata.injection_positive",
                int(meta.get("duplicates_injected", 0)) > 0
                and int(meta.get("missing_cells_injected", 0)) > 0
                and int(meta.get("late_events_injected", 0)) > 0
                and int(meta.get("failure_rows", 0)) > 0,
                "compteurs d'injection > 0",
            )
    failed = [c for c in checks if not c["ok"]]
    return {
        "schema": VALIDATION_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "stream_dir": str(stream_dir),
        "metadata_path": str(metadata_path) if metadata_path else "",
        "valid": bool(checks) and not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "failed": failed,
        "issues": [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed],
        "summary": scan,
        "metadata": meta if meta_ok else None,
    }


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.validate_dir:
        meta_path = args.metadata or None
        report = validate_stream(args.validate_dir, metadata_path=meta_path)
        out = Path(args.validation_output) if args.validation_output else Path("data/runtime/stream_validation.json")
        atomic_write_json(out, report)
        status = "OK" if report["valid"] else "ÉCHEC"
        print(
            f"[stream] validation {status} — {report['checks_passed']}/{report['checks_total']} contrôles · "
            f"files={report['summary']['files']} rows={report['summary']['rows']} → {out}",
            flush=True,
        )
        for issue in report["issues"]:
            print(f"[stream]   - {issue}", file=sys.stderr)
        return 0 if report["valid"] else 3

    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(args.seed)

    machine_ids = [f"M{i + 1:03d}" for i in range(args.machines)]
    if args.target_machine not in machine_ids:
        machine_ids[0] = args.target_machine
    baselines = {
        m: {
            "temp": 60.0 + rng.normal(0, 2.0),
            "vib": 2.0 + rng.normal(0, 0.1),
            "pres": 5.0 + rng.normal(0, 0.1),
        }
        for m in machine_ids
    }

    start = pd.Timestamp.now().floor("s")
    emitted = 0
    rows_written = 0
    duplicates_injected = 0
    missing_cells_injected = 0
    late_events_injected = 0
    failure_rows = 0
    timeline = []
    files_detail = []

    for step in range(args.steps):
        sim_time = start + pd.Timedelta(seconds=step * args.sim_step_seconds)
        records = []
        target_state = "normal"
        for mid in machine_ids:
            b = baselines[mid]
            temp = b["temp"] + rng.normal(0, 1.0)
            vib = b["vib"] + rng.normal(0, 0.07)
            pres = b["pres"] + rng.normal(0, 0.05)
            panne = 0
            state = "normal"
            is_target = mid == args.target_machine
            if mid == args.target_machine:
                if args.ramp_start_step <= step < args.failure_step:
                    p = (step - args.ramp_start_step) / max(args.failure_step - args.ramp_start_step, 1)
                    smooth = p * p * (3 - 2 * p)
                    temp += 30.0 * smooth
                    vib += 6.0 * smooth
                    pres -= 2.0 * smooth
                    state = "ramp"
                elif step >= args.failure_step:
                    temp += 31.0
                    vib += 6.2
                    pres -= 2.05
                    panne = 1
                    state = "failure"
            if is_target:
                target_state = state
            records.append(
                {
                    "machine_id": mid,
                    "event_time": sim_time.strftime("%Y-%m-%d %H:%M:%S"),
                    "temperature": round(float(temp), 2),
                    "vibration": round(max(float(vib), 0.0), 3),
                    "pression": round(max(float(pres), 0.3), 3),
                    "panne": panne,
                }
            )

        df = pd.DataFrame(records)

        # duplicate one record occasionally
        if step % 7 == 0:
            df = pd.concat([df, df.iloc[[0]]], ignore_index=True)
            duplicates_injected += 1
        # missing sensor cell occasionally
        if step % 11 == 0 and len(df):
            df.loc[df.index[-1], "temperature"] = np.nan
            missing_cells_injected += 1
        # late event: old event_time arriving now (more than 10-min watermark)
        if args.late_every and step > 0 and step % args.late_every == 0:
            late_time = (sim_time - pd.Timedelta(minutes=15)).strftime("%Y-%m-%d %H:%M:%S")
            df = pd.concat(
                [
                    df,
                    pd.DataFrame(
                        [
                            {
                                "machine_id": machine_ids[-1],
                                "event_time": late_time,
                                "temperature": 61.0,
                                "vibration": 2.0,
                                "pression": 5.0,
                                "panne": 0,
                            }
                        ]
                    ),
                ],
                ignore_index=True,
            )
            late_events_injected += 1

        failure_rows += int((pd.to_numeric(df["panne"], errors="coerce").fillna(0) == 1).sum())
        filename = out / f"stream_{step:04d}_{sim_time.strftime('%Y%m%d%H%M%S')}.csv"
        atomic_write_csv(df, filename)
        file_rows = len(df)
        emitted += 1
        rows_written += file_rows
        timeline.append({"step": step, "file": filename.name, "target_state": target_state})
        files_detail.append(
            {
                "name": filename.name,
                "rows": file_rows,
                "bytes": filename.stat().st_size,
                "sha256": file_sha256(filename),
            }
        )
        if step >= args.ramp_start_step and step <= args.failure_step + 3:
            print(f"[stream] step={step:03d} file={filename.name} target={args.target_machine} state={target_state} "
                  f"temp={df.loc[df.machine_id == args.target_machine, 'temperature'].iloc[0]:.1f}")
        if args.batch_seconds > 0:
            time.sleep(args.batch_seconds)

    meta = {
        "schema": STREAM_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "files": emitted,
        "rows": rows_written,
        "machines": args.machines,
        "target_machine": args.target_machine,
        "ramp_start_step": args.ramp_start_step,
        "failure_step": args.failure_step,
        "sim_step_seconds": args.sim_step_seconds,
        "duplicates_injected": duplicates_injected,
        "missing_cells_injected": missing_cells_injected,
        "late_events_injected": late_events_injected,
        "failure_rows": failure_rows,
        "output": str(out),
        "timeline": timeline,
        "files_detail": files_detail,
    }
    if args.metadata:
        atomic_write_json(args.metadata, meta)

    # Self-check the produced stream (writes alongside metadata when available)
    report = validate_stream(out, metadata=meta)
    report_path = (
        Path(args.metadata).with_name("stream_validation.json")
        if args.metadata
        else out / "stream_validation.json"
    )
    atomic_write_json(report_path, report)
    print(f"[stream] terminé: {emitted} fichiers, {rows_written} lignes -> {out}")
    if not report["valid"]:
        for issue in report["issues"]:
            print(f"[stream]   - {issue}", file=sys.stderr)
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
