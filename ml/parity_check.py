#!/usr/bin/env python3
"""Offline vs streaming feature parity validator (Motee — slice V4).

The streaming job computes 30-minute sliding-window features with Spark
``groupBy(window(...)).agg(...)`` while batch scoring relies on the feature
contract in ``ml/features.py``.  This module recomputes the windows in pure
Python from validated measurements, compares them with
``streaming/transforms.py`` (the deterministic reference of the streaming
logic) and checks both feature-vector assembly paths:

  * offline contract: ``ml.features.feature_vector(...)``
  * streaming path  : ``streaming.inference.assemble_feature_vector(...)``

No PySpark is required; the CLI writes ``feature_parity.json`` consumed by
``GET /api/model/features``.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sys
import time
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

ROOT = Path(__file__).resolve().parents[1]
for _path in (ROOT, ROOT / "ml", ROOT / "streaming"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from ml import features as ml_features  # noqa: E402
from streaming import transforms as stream_transforms  # noqa: E402

SCHEMA = "maintenance-predictive.feature-parity/v1"
VALIDATION_SCHEMA = "maintenance-predictive.feature-parity-validation/v1"
SENSORS = ("temperature", "vibration", "pression")
STATS = ("mean", "std", "max", "range")
FEATURE_COLS = [f"{sensor}_{stat}_30m" for sensor in SENSORS for stat in STATS]
SCHEMA_COLS = ["machine_id", "event_time", "temperature", "vibration", "pression", "panne"]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Parité des features offline / streaming")
    p.add_argument("--input", default="data/sample/raw", help="CSV brut/nettoyé (fichier ou dossier)")
    p.add_argument("--manifest", default="data/artifacts/model_manifest.json")
    p.add_argument("--output", default="data/artifacts/feature_parity.json")
    p.add_argument("--window-minutes", type=int, default=30)
    p.add_argument("--slide-minutes", type=int, default=1)
    p.add_argument("--min-count", type=int, default=5)
    p.add_argument("--max-rows", type=int, default=0, help="0 = toutes les lignes valides")
    p.add_argument("--tolerance", type=float, default=1e-5)
    p.add_argument("--log-level", default="WARN")
    return p.parse_args(argv)


def _iter_csv_paths(input_path: str | Path) -> list[Path]:
    path = Path(input_path)
    if path.is_dir():
        return sorted(path.glob("*.csv"))
    return [path] if path.exists() else []


def load_valid_rows(
    input_path: str | Path,
    max_rows: int = 0,
) -> tuple[list[dict[str, Any]], int, int]:
    """Read CSV files and return (valid parsed rows, invalid count, files read)."""
    rows: list[dict[str, Any]] = []
    invalid = 0
    files = _iter_csv_paths(input_path)
    for file_path in files:
        with file_path.open(encoding="utf-8", errors="replace", newline="") as fh:
            reader = csv.reader(fh)
            for values in reader:
                if not values or not any(v.strip() for v in values):
                    continue
                if values[0].strip() == "machine_id":
                    continue
                if len(values) != len(SCHEMA_COLS):
                    invalid += 1
                    continue
                parsed = stream_transforms.parse_row(dict(zip(SCHEMA_COLS, values)))
                if parsed is None:
                    invalid += 1
                    continue
                rows.append(parsed)
                if max_rows and len(rows) >= max_rows:
                    return rows, invalid, len(files)
    return rows, invalid, len(files)


def offline_feature_windows(
    rows: Iterable[Mapping[str, Any]],
    window_minutes: int = 30,
    slide_minutes: int = 1,
    min_count: int = 5,
) -> dict[tuple[str, int], dict[str, Any]]:
    """Independent offline reference implementation of the 12 features."""
    window_ms = int(window_minutes) * 60_000
    slide_ms = int(slide_minutes) * 60_000
    if window_ms <= 0 or slide_ms <= 0 or slide_ms > window_ms:
        raise ValueError("fenêtre/glissement invalides")
    per_window = max(1, window_ms // slide_ms)
    acc: dict[tuple[str, int], dict[str, Any]] = {}
    for row in rows:
        event_ms = row.get("event_ms")
        if event_ms is None:
            event_ms = stream_transforms.parse_event_ms(row.get("event_time"))
        if event_ms is None:
            continue
        values = {}
        for sensor in SENSORS:
            raw = row.get(sensor)
            try:
                val = float(raw)
            except (TypeError, ValueError):
                val = None
            if val is None or not math.isfinite(val):
                values = {}
                break
            values[sensor] = val
        if not values:
            continue
        event_ms = int(event_ms)
        last_start = (event_ms // slide_ms) * slide_ms
        for step in range(per_window):
            start = last_start - step * slide_ms
            key = (str(row.get("machine_id")), int(start))
            item = acc.get(key)
            if item is None:
                item = {"count": 0}
                for sensor in SENSORS:
                    item[f"{sensor}_values"] = [0.0, 0.0, float("inf"), float("-inf")]
                acc[key] = item
            item["count"] += 1
            for sensor in SENSORS:
                val = values[sensor]
                slot = item[f"{sensor}_values"]
                slot[0] += val
                slot[1] += val * val
                slot[2] = min(slot[2], val)
                slot[3] = max(slot[3], val)

    out: dict[tuple[str, int], dict[str, Any]] = {}
    for (machine_id, start), item in acc.items():
        n = item["count"]
        if n < max(1, int(min_count)):
            continue
        rec: dict[str, Any] = {
            "machine_id": machine_id,
            "window_start_ms": int(start),
            "window_end_ms": int(start + window_ms),
            "count": int(n),
        }
        for sensor in SENSORS:
            total, total_sq, low, high = item[f"{sensor}_values"]
            mean = total / n
            variance = max(0.0, total_sq / n - mean * mean)
            rec[f"{sensor}_mean_30m"] = round(mean, 6)
            rec[f"{sensor}_std_30m"] = round(math.sqrt(variance), 6)
            rec[f"{sensor}_max_30m"] = round(high, 6)
            rec[f"{sensor}_range_30m"] = round(high - low, 6)
        out[(machine_id, int(start))] = rec
    return out


def streaming_feature_windows(
    rows: Iterable[Mapping[str, Any]],
    window_minutes: int = 30,
    slide_minutes: int = 1,
    min_count: int = 5,
) -> dict[tuple[str, int], dict[str, Any]]:
    records = stream_transforms.feature_windows(
        rows,
        window_minutes=window_minutes,
        slide_minutes=slide_minutes,
        min_count=min_count,
    )
    return {(str(r["machine_id"]), int(r["window_start_ms"])): r for r in records}


def compare_feature_windows(
    offline: Mapping[tuple[str, int], Mapping[str, Any]],
    streaming: Mapping[tuple[str, int], Mapping[str, Any]],
    feature_names: list[str] | None = None,
    tolerance: float = 1e-5,
) -> dict[str, Any]:
    names = list(feature_names or FEATURE_COLS)
    offline_keys = set(offline)
    streaming_keys = set(streaming)
    missing = sorted(offline_keys - streaming_keys)
    extra = sorted(streaming_keys - offline_keys)
    max_diff = 0.0
    mismatches: list[str] = []
    for key in sorted(offline_keys & streaming_keys):
        left = offline[key]
        right = streaming[key]
        if int(left.get("count", 0)) != int(right.get("count", 0)):
            mismatches.append(f"{key}:count {left.get('count')} != {right.get('count')}")
        for name in names:
            a = float(left.get(name, 0.0))
            b = float(right.get(name, 0.0))
            diff = abs(a - b)
            max_diff = max(max_diff, diff)
            if diff > tolerance:
                mismatches.append(f"{key}:{name} {a} != {b}")
                if len(mismatches) >= 20:
                    break
        if len(mismatches) >= 20:
            break
    return {
        "keys_match": offline_keys == streaming_keys and bool(offline_keys),
        "windows_offline": len(offline_keys),
        "windows_streaming": len(streaming_keys),
        "missing_windows": len(missing),
        "extra_windows": len(extra),
        "features_match": not mismatches,
        "max_abs_diff": round(max_diff, 9),
        "tolerance": float(tolerance),
        "mismatches": mismatches,
    }


def _check(checks: list[dict[str, Any]], name: str, ok: bool, detail: str = "") -> None:
    checks.append({"name": name, "ok": bool(ok), "detail": detail})


def _validate_manifest(manifest: Any) -> dict[str, Any]:
    try:
        from streaming import inference as si  # noqa: PLC0415

        return si.validate_manifest(manifest)
    except Exception:  # noqa: BLE001 - fallback to the core contract check
        return ml_features.validate_model_contract(manifest)


def build_parity_report(
    rows: Iterable[Mapping[str, Any]],
    *,
    manifest: Any = None,
    input_label: str = "",
    invalid_rows: int = 0,
    window_minutes: int = 30,
    slide_minutes: int = 1,
    min_count: int = 5,
    tolerance: float = 1e-5,
    feature_names: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Compare offline and streaming windows and validate the feature paths."""
    from streaming import inference as si  # noqa: PLC0415

    names = list(feature_names or FEATURE_COLS)
    parsed: list[dict[str, Any]] = []
    local_invalid = int(invalid_rows)
    for raw in rows:
        row = raw if isinstance(raw, Mapping) else {}
        if "event_ms" in row:
            parsed.append(dict(row))
            continue
        normalized = stream_transforms.parse_row(row)
        if normalized is None:
            local_invalid += 1
        else:
            parsed.append(normalized)

    t0 = time.time()
    offline = offline_feature_windows(parsed, window_minutes, slide_minutes, min_count)
    streaming = streaming_feature_windows(parsed, window_minutes, slide_minutes, min_count)
    comparison = compare_feature_windows(offline, streaming, names, tolerance)

    checks: list[dict[str, Any]] = []
    contract = ml_features.feature_contract()
    _check(
        checks,
        "parity.feature_contract",
        contract["features"] == FEATURE_COLS == names and len(names) == 12,
        f"features={len(names)} contract={len(contract['features'])}",
    )
    if manifest is not None:
        manifest_report = _validate_manifest(manifest)
        _check(
            checks,
            "parity.manifest",
            bool(manifest_report.get("valid")),
            f"valid={manifest_report.get('valid')} checks={manifest_report.get('checks_passed')}/{manifest_report.get('checks_total')}",
        )
    else:
        _check(checks, "parity.manifest", False, "manifeste modèle absent")
    _check(
        checks,
        "parity.windows_present",
        bool(offline) and bool(streaming),
        f"offline={len(offline)} streaming={len(streaming)} rows={len(parsed)}",
    )
    _check(
        checks,
        "parity.window_keys",
        comparison["keys_match"],
        f"missing={comparison['missing_windows']} extra={comparison['extra_windows']}",
    )
    _check(
        checks,
        "parity.values",
        comparison["features_match"],
        f"max_abs_diff={comparison['max_abs_diff']} tol={tolerance} mismatches={len(comparison['mismatches'])}",
    )

    vector_errors: list[str] = []
    bounds_errors = 0
    finite_ok = True
    for key, rec in streaming.items():
        expected = [float(rec.get(name, 0.0)) for name in names]
        try:
            offline_vec = ml_features.feature_vector(rec, names)
            streaming_vec = si.assemble_feature_vector(rec)
        except Exception as exc:  # noqa: BLE001
            vector_errors.append(f"{key}:{exc}")
            continue
        if offline_vec != expected:
            vector_errors.append(f"{key}:offline order/values")
        if streaming_vec != expected:
            vector_errors.append(f"{key}:streaming order/values")
        if int(rec.get("window_end_ms", 0)) - int(rec.get("window_start_ms", 0)) != int(window_minutes) * 60_000:
            bounds_errors += 1
        for name in names:
            if not math.isfinite(float(rec.get(name, 0.0))):
                finite_ok = False
        if len(vector_errors) >= 10:
            break
    _check(
        checks,
        "parity.vector_order",
        not vector_errors and bool(streaming),
        f"erreurs={len(vector_errors)}" if vector_errors else f"{len(streaming)} vecteurs alignés",
    )
    _check(
        checks,
        "parity.window_bounds",
        bounds_errors == 0 and bool(streaming),
        f"window_ms={int(window_minutes) * 60_000} erreurs={bounds_errors}",
    )
    _check(checks, "parity.finite_values", finite_ok and bool(streaming), "valeurs finies sur toutes les fenêtres")

    failed = [c for c in checks if not c["ok"]]
    issues = [f"{c['name']}: {c['detail']}".strip() for c in failed]
    machines = sorted({k[0] for k in streaming})
    return {
        "schema": SCHEMA,
        "validation_schema": VALIDATION_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "elapsed_seconds": round(time.time() - t0, 3),
        "valid": bool(checks) and not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "failed": failed,
        "issues": issues,
        "params": {
            "window_minutes": int(window_minutes),
            "slide_minutes": int(slide_minutes),
            "min_count": int(min_count),
            "tolerance": float(tolerance),
        },
        "contract": {
            "schema": contract["schema"],
            "feature_count": len(names),
            "features": list(contract["features"]),
        },
        "comparison": comparison,
        "summary": {
            "rows_valid": len(parsed),
            "rows_invalid": local_invalid,
            "windows": len(streaming),
            "machines": len(machines),
            "feature_count": len(names),
            "max_abs_diff": comparison["max_abs_diff"],
        },
        "sources": {"input": input_label, "manifest": "model_manifest.json" if manifest is not None else ""},
    }


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    manifest_path = Path(args.manifest)
    manifest = None
    if manifest_path.exists():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            manifest = None
    rows, invalid, files = load_valid_rows(args.input, max_rows=max(0, args.max_rows))
    report = build_parity_report(
        rows,
        manifest=manifest,
        input_label=str(args.input),
        invalid_rows=invalid,
        window_minutes=args.window_minutes,
        slide_minutes=args.slide_minutes,
        min_count=args.min_count,
        tolerance=args.tolerance,
    )
    report["sources"].update({"manifest": str(args.manifest), "files": files})
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    status = "OK" if report["valid"] else "ÉCHEC"
    print(
        f"[parity] {status} — {report['checks_passed']}/{report['checks_total']} contrôles · "
        f"{report['summary']['windows']} fenêtres · {report['summary']['machines']} machine(s) · "
        f"écart max={report['summary']['max_abs_diff']} → {out}",
        flush=True,
    )
    for issue in report["issues"]:
        print(f"[parity]   - {issue}", file=sys.stderr)
    return 0 if report["valid"] else 3


if __name__ == "__main__":
    raise SystemExit(main())
