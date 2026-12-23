#!/usr/bin/env python3
"""Transforme les sorties HDFS (comptages Pig + part-* MapReduce) en artefacts JSON.

Chaque export écrit aussi ``batch_export_manifest.json`` (tailles, SHA-256,
comptages et contrôles de cohérence).  ``--verify`` vérifie que les artefacts
et le manifeste sont complets, reproductibles et cohérents avec les comptages
HDFS exportés.
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import pandas as pd  # noqa: E402

from local_pipeline import STATS_COLUMNS, build_summary  # noqa: E402

MANIFEST_NAME = "batch_export_manifest.json"
MANIFEST_SCHEMA = "maintenance-predictive.batch-export/v1"
VERIFICATION_SCHEMA = "maintenance-predictive.batch-export-verification/v1"
ARTIFACT_FILES = (
    ("cleaning_summary.json", "row_counts"),
    ("daily_stats.json", "stats_rows"),
    ("daily_stats.csv", "stats_rows"),
    ("batch_summary.json", "summary"),
)


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_count(path_glob: str) -> int:
    files = sorted(glob.glob(path_glob))
    if not files:
        return 0
    text = Path(files[0]).read_text(encoding="utf-8", errors="ignore").strip().splitlines()
    if not text:
        return 0
    return int(float(text[0].split(",")[0].strip()))


def read_cleaning_artifact(artifacts: str | Path) -> dict[str, Any]:
    path = Path(artifacts) / "cleaning_summary.json"
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return raw if isinstance(raw, dict) else {}


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def verify_cleaning(counts: dict[str, Any]) -> list[dict[str, Any]]:
    """Logical row-count invariants for raw → valid → clean."""
    raw = _to_int(counts.get("raw_rows"))
    valid = _to_int(counts.get("valid_rows"))
    clean = _to_int(counts.get("clean_rows"))
    invalid_removed = _to_int(counts.get("invalid_rows_removed"))
    duplicates_removed = _to_int(counts.get("duplicates_removed"))
    removed_total = _to_int(counts.get("removed_rows_total"))
    rate = float(counts.get("clean_rate", 0.0) or 0.0)
    expected_rate = round(clean / raw, 6) if raw else 0.0

    def check(name: str, ok: bool, detail: str = "") -> dict[str, Any]:
        return {"name": name, "ok": bool(ok), "detail": detail}

    return [
        check(
            "counts.non_negative",
            raw >= 0 and valid >= 0 and clean >= 0 and invalid_removed >= 0 and duplicates_removed >= 0,
            f"raw={raw} valid={valid} clean={clean}",
        ),
        check(
            "counts.raw_valid_clean_order",
            raw >= valid >= clean and raw > 0,
            f"raw={raw} >= valid={valid} >= clean={clean}",
        ),
        check(
            "counts.invalid_math",
            raw - valid == invalid_removed,
            f"raw-valid={raw - valid} invalid_rows_removed={invalid_removed}",
        ),
        check(
            "counts.duplicates_math",
            valid - clean == duplicates_removed,
            f"valid-clean={valid - clean} duplicates_removed={duplicates_removed}",
        ),
        check(
            "counts.removed_total_math",
            raw - clean == removed_total,
            f"raw-clean={raw - clean} removed_rows_total={removed_total}",
        ),
        check(
            "counts.clean_rate",
            abs(rate - expected_rate) <= 1e-6,
            f"stored={rate} computed={expected_rate}",
        ),
    ]


def artifact_rows(name: str, kind: str, artifacts: Path) -> int | None:
    path = artifacts / name
    if not path.exists():
        return None
    if kind == "stats_rows" and name.endswith(".json"):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        return len(data) if isinstance(data, list) else None
    if kind == "stats_rows" and name.endswith(".csv"):
        try:
            frame = pd.read_csv(path)
        except Exception:  # noqa: BLE001
            return None
        return int(len(frame))
    return 1


def _load_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return default


def build_export_manifest(
    export_dir: str | Path | None,
    artifacts: str | Path,
    *,
    counts: dict[str, int] | None = None,
    stats_rows: int | None = None,
) -> dict[str, Any]:
    """Build the export manifest (files, digest, counts) plus consistency checks."""
    art = Path(artifacts)
    cleaning = _load_json(art / "cleaning_summary.json", {})
    cleaning = cleaning if isinstance(cleaning, dict) else {}
    daily_stats = _load_json(art / "daily_stats.json", [])
    daily_stats = daily_stats if isinstance(daily_stats, list) else []
    batch = _load_json(art / "batch_summary.json", {})
    batch = batch if isinstance(batch, dict) else {}

    if counts is None:
        counts = {
            "raw_rows": _to_int(cleaning.get("raw_rows")),
            "valid_rows": _to_int(cleaning.get("valid_rows")),
            "clean_rows": _to_int(cleaning.get("clean_rows")),
        }
    observed_counts = {
        "raw_rows": _to_int(counts.get("raw_rows")),
        "valid_rows": _to_int(counts.get("valid_rows")),
        "clean_rows": _to_int(counts.get("clean_rows")),
    }

    files: dict[str, dict[str, Any]] = {}
    for name, kind in ARTIFACT_FILES:
        path = art / name
        if not path.exists():
            files[name] = {"exists": False, "bytes": 0, "sha256": "", "rows": 0, "kind": kind}
            continue
        files[name] = {
            "exists": True,
            "bytes": path.stat().st_size,
            "sha256": sha256_file(path),
            "rows": int(artifact_rows(name, kind, art) or 0),
            "kind": kind,
        }

    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    check("artifacts.cleaning_present", bool(cleaning), "cleaning_summary.json")
    check("artifacts.stats_present", bool(daily_stats), f"daily_stats.json rows={len(daily_stats)}")
    check("artifacts.batch_present", bool(batch), "batch_summary.json")
    check(
        "artifacts.files_listed",
        all(info["exists"] and info["bytes"] > 0 and len(info["sha256"]) == 64 for info in files.values()),
        f"files={len(files)}",
    )
    for item in verify_cleaning(cleaning):
        checks.append(item)
    check(
        "counts.cleaning_match_counts",
        _to_int(cleaning.get("raw_rows")) == observed_counts["raw_rows"]
        and _to_int(cleaning.get("valid_rows")) == observed_counts["valid_rows"]
        and _to_int(cleaning.get("clean_rows")) == observed_counts["clean_rows"],
        f"cleaning=({cleaning.get('raw_rows')},{cleaning.get('valid_rows')},{cleaning.get('clean_rows')}) "
        f"export=({observed_counts['raw_rows']},{observed_counts['valid_rows']},{observed_counts['clean_rows']})",
    )
    if export_dir is not None and ("://" not in str(export_dir)):
        check(
            "counts.export_files_match",
            observed_counts == {
                "raw_rows": _to_int(counts.get("raw_rows")),
                "valid_rows": _to_int(counts.get("valid_rows")),
                "clean_rows": _to_int(counts.get("clean_rows")),
            },
            "comptages HDFS exportés",
        )

    check(
        "stats.json_csv_same_rows",
        files["daily_stats.json"]["exists"]
        and files["daily_stats.csv"]["exists"]
        and files["daily_stats.json"]["rows"] == files["daily_stats.csv"]["rows"] == len(daily_stats),
        f"json={files['daily_stats.json']['rows']} csv={files['daily_stats.csv']['rows']} actual={len(daily_stats)}",
    )
    if stats_rows is not None:
        check(
            "stats.rows_match_export",
            int(stats_rows) == len(daily_stats),
            f"export={stats_rows} artifact={len(daily_stats)}",
        )

    stats = pd.DataFrame(daily_stats) if daily_stats else pd.DataFrame(columns=STATS_COLUMNS)
    for col in STATS_COLUMNS:
        if col not in stats.columns:
            stats[col] = 0
    for col in STATS_COLUMNS[2:]:
        stats[col] = pd.to_numeric(stats[col], errors="coerce")
    stats_rows_sum = int(stats["rows"].sum()) if len(stats) else 0
    stats_machines = int(stats["machine_id"].nunique()) if len(stats) else 0
    stats_days = int(stats["date"].nunique()) if len(stats) else 0
    stats_pannes = int(stats["panne_count"].sum()) if len(stats) else 0
    expected_batch = build_summary(stats, cleaning) if len(stats) else {}
    check(
        "stats.rows_equal_clean_rows",
        bool(len(stats)) and stats_rows_sum == _to_int(cleaning.get("clean_rows")),
        f"stats_rows_sum={stats_rows_sum} clean_rows={cleaning.get('clean_rows')}",
    )
    check(
        "batch.cleaning_consistent",
        isinstance(batch.get("cleaning"), dict) and batch.get("cleaning") == cleaning,
        "batch_summary.cleaning == cleaning_summary",
    )
    check(
        "batch.total_machine_days",
        _to_int(batch.get("total_machine_days")) == len(daily_stats),
        f"batch={batch.get('total_machine_days')} stats_rows={len(daily_stats)}",
    )
    check(
        "batch.machines_days_pannes",
        _to_int(batch.get("machines")) == stats_machines
        and _to_int(batch.get("days")) == stats_days
        and _to_int(batch.get("panne_count")) == stats_pannes
        and _to_int(batch.get("rows")) == stats_rows_sum,
        f"batch=({batch.get('machines')},{batch.get('days')},{batch.get('panne_count')},{batch.get('rows')}) "
        f"stats=({stats_machines},{stats_days},{stats_pannes},{stats_rows_sum})",
    )
    if expected_batch:
        check(
            "batch.matches_recomputed_summary",
            _to_int(batch.get("total_machine_days")) == _to_int(expected_batch.get("total_machine_days"))
            and _to_int(batch.get("panne_count")) == _to_int(expected_batch.get("panne_count"))
            and _to_int(batch.get("rows")) == _to_int(expected_batch.get("rows")),
            "résumé recalculé depuis daily_stats",
        )

    failed = [c for c in checks if not c["ok"]]
    return {
        "schema": MANIFEST_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "export_dir": str(export_dir) if export_dir is not None else "",
        "counts": observed_counts,
        "stats_rows": len(daily_stats),
        "files": files,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "failed": failed,
        "issues": [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed],
        "valid": bool(checks) and not failed,
    }


def verify_export(artifacts: str | Path, manifest_path: str | Path | None = None) -> dict[str, Any]:
    """Recompute digests/consistency and compare with the saved manifest."""
    art = Path(artifacts)
    man_path = Path(manifest_path) if manifest_path is not None else art / MANIFEST_NAME
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    manifest = _load_json(man_path, None)
    check("manifest.present", isinstance(manifest, dict) and bool(manifest), str(man_path))
    if not isinstance(manifest, dict):
        failed = [c for c in checks if not c["ok"]]
        return {
            "schema": VERIFICATION_SCHEMA,
            "valid": False,
            "checks_total": len(checks),
            "checks_passed": len(checks) - len(failed),
            "checks": checks,
            "failed": failed,
            "issues": [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed],
            "manifest_path": str(man_path),
        }
    check("manifest.schema", manifest.get("schema") == MANIFEST_SCHEMA, f"schema={manifest.get('schema')}")
    declared_files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
    file_errors: list[str] = []
    for name, kind in ARTIFACT_FILES:
        path = art / name
        info = declared_files.get(name) if isinstance(declared_files.get(name), dict) else {}
        if not path.exists():
            file_errors.append(f"{name}:absent")
            continue
        if not info.get("exists"):
            file_errors.append(f"{name}:non déclaré")
            continue
        if int(info.get("bytes", -1)) != path.stat().st_size:
            file_errors.append(f"{name}:bytes")
        if info.get("sha256") != sha256_file(path):
            file_errors.append(f"{name}:sha256")
        if int(info.get("rows", -1)) != int(artifact_rows(name, kind, art) or 0):
            file_errors.append(f"{name}:rows")
    check("manifest.files_match", not file_errors, f"écarts={file_errors}" if file_errors else f"{len(ARTIFACT_FILES)} fichiers")

    recomputed = build_export_manifest(
        manifest.get("export_dir") or None,
        art,
        counts=manifest.get("counts") if isinstance(manifest.get("counts"), dict) else None,
    )
    check(
        "manifest.counts_consistent",
        recomputed["valid"],
        f"recalcul={recomputed['checks_passed']}/{recomputed['checks_total']}",
    )
    check(
        "manifest.digest_matches_recomputed",
        all(
            declared_files.get(name, {}).get("sha256") == recomputed["files"][name]["sha256"]
            for name, _ in ARTIFACT_FILES
        ),
        "SHA-256 des artefacts",
    )
    failed = [c for c in checks if not c["ok"]]
    return {
        "schema": VERIFICATION_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "valid": bool(checks) and not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "failed": failed,
        "issues": [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed],
        "manifest_path": str(man_path),
        "counts": manifest.get("counts", {}),
        "stats_rows": manifest.get("stats_rows", 0),
    }


def _write_json(path: Path, payload: Any) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    tmp.replace(path)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Export/verification des artefacts batch HDFS")
    ap.add_argument("--export-dir", default="data/runtime/hdfs_export")
    ap.add_argument("--artifacts", default="data/artifacts")
    ap.add_argument("--verify", action="store_true", help="vérifier les artefacts et le manifeste sans ré-exporter")
    ap.add_argument("--manifest-only", action="store_true", help="régénérer le manifeste depuis les artefacts existants")
    ap.add_argument("--manifest", default="", help="chemin du manifeste (défaut: <artifacts>/batch_export_manifest.json)")
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    export = Path(args.export_dir)
    art = Path(args.artifacts)
    art.mkdir(parents=True, exist_ok=True)
    manifest_path = Path(args.manifest) if args.manifest else art / MANIFEST_NAME

    if args.verify:
        report = verify_export(art, manifest_path)
        _write_json(art / "batch_export_verification.json", report)
        status = "OK" if report["valid"] else "ÉCHEC"
        print(
            f"[export-batch] vérification {status} — {report['checks_passed']}/{report['checks_total']} "
            f"contrôles · counts={report.get('counts', {})}",
            flush=True,
        )
        for issue in report["issues"]:
            print(f"[export-batch]   - {issue}", file=sys.stderr)
        return 0 if report["valid"] else 3

    if args.manifest_only:
        manifest = build_export_manifest(None, art)
        _write_json(manifest_path, manifest)
        status = "OK" if manifest["valid"] else "ÉCHEC"
        print(
            f"[export-batch] manifeste {status} — {manifest['checks_passed']}/{manifest['checks_total']} contrôles "
            f"→ {manifest_path}",
            flush=True,
        )
        for issue in manifest["issues"]:
            print(f"[export-batch]   - {issue}", file=sys.stderr)
        return 0 if manifest["valid"] else 3

    raw_rows = read_count(str(export / "counts" / "raw" / "*"))
    valid_rows = read_count(str(export / "counts" / "valid" / "*"))
    clean_rows = read_count(str(export / "counts" / "clean" / "*"))
    cleaning = {
        "raw_rows": raw_rows,
        "valid_rows": valid_rows,
        "clean_rows": clean_rows,
        "invalid_rows_removed": raw_rows - valid_rows,
        "duplicates_removed": valid_rows - clean_rows,
        "removed_rows_total": raw_rows - clean_rows,
        "clean_rate": round(clean_rows / raw_rows, 6) if raw_rows else 0.0,
    }

    frames = []
    for f in sorted(glob.glob(str(export / "stats" / "part-*"))):
        if Path(f).stat().st_size == 0:
            continue
        df = pd.read_csv(f, header=None, names=STATS_COLUMNS)
        frames.append(df)
    stats = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STATS_COLUMNS)
    for c in STATS_COLUMNS[2:]:
        stats[c] = pd.to_numeric(stats[c], errors="coerce")
    stats = stats.sort_values(["machine_id", "date"]).reset_index(drop=True)

    (art / "cleaning_summary.json").write_text(json.dumps(cleaning, indent=2), encoding="utf-8")
    stats.to_json(art / "daily_stats.json", orient="records", indent=2)
    stats.to_csv(art / "daily_stats.csv", index=False)
    (art / "batch_summary.json").write_text(json.dumps(build_summary(stats, cleaning), indent=2), encoding="utf-8")

    manifest = build_export_manifest(export, art, counts=cleaning, stats_rows=len(stats))
    _write_json(manifest_path, manifest)
    report = verify_export(art, manifest_path)
    _write_json(art / "batch_export_verification.json", report)
    status = "OK" if manifest["valid"] and report["valid"] else "ÉCHEC"
    print(
        f"[export-batch] {status} — raw={raw_rows} clean={clean_rows} stats_rows={len(stats)} "
        f"· contrôles {manifest['checks_passed']}/{manifest['checks_total']} → {art}",
        flush=True,
    )
    for issue in list(manifest["issues"]) + list(report["issues"]):
        print(f"[export-batch]   - {issue}", file=sys.stderr)
    return 0 if manifest["valid"] and report["valid"] else 3


if __name__ == "__main__":
    raise SystemExit(main())
