#!/usr/bin/env python3
"""Generate PNG figures from warehouse artifacts (matplotlib, no Spark needed).

Reads data/artifacts/warehouse_summary.json, queries_results.json and
benchmark.json, then writes figures to data/artifacts/plots/.

Pure helpers (benchmark summary/series/validation, plot metadata and plot
directory validation) are importable without matplotlib; matplotlib is imported
lazily inside ``render_plots``.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

PLOT_TITLES = {
    "daily_activity.png": "Activité quotidienne",
    "threshold_exceedance.png": "Dépassements de seuils",
    "hourly_failure_profile.png": "Profil horaire des pannes",
    "benchmark_latency.png": "Latence du benchmark",
    "benchmark_storage.png": "Empreinte disque",
}
PLOT_FILENAMES = tuple(PLOT_TITLES)
BENCHMARK_VALIDATION_SCHEMA = "maintenance-predictive.benchmark-validation/v1"
PLOTS_VALIDATION_SCHEMA = "maintenance-predictive.plots-validation/v1"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Graphiques de l'entrepôt et du benchmark")
    p.add_argument("--artifacts", default="data/artifacts")
    p.add_argument("--output-dir", default="data/artifacts/plots")
    p.add_argument("--dpi", type=int, default=110)
    return p.parse_args()


def load_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return default


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def query_as_dicts(queries: list[dict[str, Any]], name: str) -> list[dict[str, Any]]:
    for q in queries:
        if q.get("name") == name:
            cols = q.get("columns") or []
            return [dict(zip(cols, row)) for row in q.get("rows") or []]
    return []


def benchmark_summary(benchmark: Any) -> dict[str, Any]:
    """Normalized, chart-friendly view of benchmark.json for the API."""
    raw = benchmark if isinstance(benchmark, dict) else {}
    formats = raw.get("formats") if isinstance(raw.get("formats"), list) else []
    rows: list[dict[str, Any]] = []
    for item in formats:
        if not isinstance(item, dict):
            continue
        full = item.get("full_scan") if isinstance(item.get("full_scan"), dict) else {}
        filtered = item.get("filtered_day") if isinstance(item.get("filtered_day"), dict) else {}
        storage_bytes = int(_to_float(item.get("storage_bytes")))
        storage_kb = _to_float(item.get("storage_kb"))
        if storage_kb <= 0 and storage_bytes > 0:
            storage_kb = round(storage_bytes / 1024, 1)
        rows.append(
            {
                "format": str(item.get("format", "")),
                "label": str(item.get("label", item.get("format", ""))),
                "storage_bytes": storage_bytes,
                "storage_kb": round(storage_kb, 1),
                "full_scan_median_ms": round(_to_float(full.get("median_ms")), 1),
                "filtered_day_median_ms": round(_to_float(filtered.get("median_ms")), 1),
                "speedup_full_scan_vs_csv": _to_float(item.get("speedup_full_scan_vs_csv")),
                "speedup_filtered_vs_csv": _to_float(item.get("speedup_filtered_vs_csv")),
                "storage_ratio_vs_csv": _to_float(item.get("storage_ratio_vs_csv")),
            }
        )
    fastest = ""
    if rows:
        eligible = [r for r in rows if r["full_scan_median_ms"] > 0]
        if eligible:
            fastest = min(eligible, key=lambda r: r["full_scan_median_ms"])["format"]
    dataset = raw.get("dataset") if isinstance(raw.get("dataset"), dict) else {}
    return {
        "available": bool(raw) and bool(rows),
        "runs": int(_to_float(raw.get("runs"))),
        "dataset": {
            "rows": int(_to_float(dataset.get("rows"))),
            "machines": int(_to_float(dataset.get("machines"))),
            "days": list(dataset.get("days") or []),
            "filtered_dt": str(dataset.get("filtered_dt", "")),
        },
        "consistent_results": bool(raw.get("consistent_results")),
        "fastest_format": fastest,
        "formats": rows,
    }


def benchmark_series(benchmark: Any) -> dict[str, list[Any]]:
    """Arrays ready for plotting: labels, full scan, filtered day, storage."""
    summary = benchmark_summary(benchmark)
    rows = summary["formats"]
    return {
        "labels": [r["label"] for r in rows],
        "format": [r["format"] for r in rows],
        "full_scan_ms": [r["full_scan_median_ms"] for r in rows],
        "filtered_day_ms": [r["filtered_day_median_ms"] for r in rows],
        "storage_kb": [r["storage_kb"] for r in rows],
    }


def validate_benchmark(benchmark: Any) -> dict[str, Any]:
    """Check benchmark.json consistency and format coverage."""
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    raw = benchmark if isinstance(benchmark, dict) else {}
    check("benchmark.present", bool(raw), "benchmark.json" if raw else "absent ou invalide")
    if not raw:
        return _benchmark_report(checks)
    formats = raw.get("formats") if isinstance(raw.get("formats"), list) else []
    names = [str(f.get("format", "")) for f in formats if isinstance(f, dict)]
    check(
        "benchmark.required_formats",
        {"csv", "parquet", "parquet_partitioned"} <= set(names),
        f"formats={names}",
    )
    check("benchmark.consistent_results", bool(raw.get("consistent_results")), "consistent_results")
    dataset = raw.get("dataset") if isinstance(raw.get("dataset"), dict) else {}
    rows = int(_to_float(dataset.get("rows")))
    check("benchmark.dataset_rows", rows > 0, f"rows={rows}")
    checksums = raw.get("checksums") if isinstance(raw.get("checksums"), dict) else {}
    full_values = {
        int(_to_float(item.get("full_measures")))
        for item in checksums.values()
        if isinstance(item, dict) and "full_measures" in item
    }
    check(
        "benchmark.checksums_consistent",
        bool(full_values) and full_values == {rows},
        f"full_measures={sorted(full_values)} rows={rows}",
    )
    runs = int(_to_float(raw.get("runs")))
    per_format_errors: list[str] = []
    for item in formats:
        if not isinstance(item, dict):
            continue
        fmt = str(item.get("format", "?"))
        full = item.get("full_scan") if isinstance(item.get("full_scan"), dict) else {}
        filtered = item.get("filtered_day") if isinstance(item.get("filtered_day"), dict) else {}
        storage_kb = _to_float(item.get("storage_kb"))
        storage_bytes = int(_to_float(item.get("storage_bytes")))
        if storage_kb <= 0 or storage_bytes <= 0:
            per_format_errors.append(f"{fmt}:stockage")
        if _to_float(full.get("median_ms")) <= 0:
            per_format_errors.append(f"{fmt}:full_scan")
        if _to_float(filtered.get("median_ms")) <= 0:
            per_format_errors.append(f"{fmt}:filtered_day")
        for section, expected_runs in (("full_scan", runs), ("filtered_day", runs)):
            section_doc = item.get(section) if isinstance(item.get(section), dict) else {}
            measured = section_doc.get("runs_ms") if isinstance(section_doc.get("runs_ms"), list) else []
            if expected_runs > 0 and len(measured) != expected_runs:
                per_format_errors.append(f"{fmt}:{section}.runs")
    check("benchmark.formats_metrics", not per_format_errors, f"erreurs={per_format_errors}")
    return _benchmark_report(checks)


def _benchmark_report(checks: list[dict[str, Any]]) -> dict[str, Any]:
    failed = [c for c in checks if not c["ok"]]
    return {
        "schema": BENCHMARK_VALIDATION_SCHEMA,
        "valid": bool(checks) and not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "issues": [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed],
    }


def plot_meta(written: list[str], generated_at: str = "") -> dict[str, Any]:
    return {
        "generated_at": generated_at,
        "files": [
            {"name": name, "title": PLOT_TITLES.get(name, name)}
            for name in written
        ],
    }


def _png_valid(path: Path) -> bool:
    try:
        with path.open("rb") as fh:
            return fh.read(8) == b"\x89PNG\r\n\x1a\n" and path.stat().st_size > 8
    except OSError:
        return False


def validate_plots_dir(plots_dir: str | Path) -> dict[str, Any]:
    """Validate generated PNG figures and their plots_meta.json."""
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    base = Path(plots_dir)
    check("plots.dir", base.is_dir(), str(base))
    meta_path = base / "plots_meta.json"
    meta = load_json(meta_path, None)
    meta_ok = isinstance(meta, dict) and isinstance(meta.get("files"), list)
    check("plots.meta_present", meta_ok, str(meta_path))
    meta_files = [str(f.get("name")) for f in meta.get("files", []) if isinstance(f, dict)] if meta_ok else []
    pngs = sorted(p for p in base.glob("*.png")) if base.is_dir() else []
    png_names = [p.name for p in pngs]
    check(
        "plots.files_present",
        all(name in png_names for name in meta_files) and bool(png_names),
        f"meta={meta_files} disk={png_names}",
    )
    bad_magic = [p.name for p in pngs if not _png_valid(p)]
    check("plots.png_magic", not bad_magic and bool(pngs), f"invalides={bad_magic}")
    missing_expected = [name for name in PLOT_FILENAMES if name not in png_names]
    check("plots.expected_files", not missing_expected, f"manquants={missing_expected}")
    titles_ok = all(
        isinstance(item, dict) and item.get("name") in PLOT_TITLES and bool(item.get("title"))
        for item in (meta.get("files", []) if meta_ok else [])
    )
    check("plots.meta_titles", bool(meta_files) and titles_ok, f"titres manquants")
    failed = [c for c in checks if not c["ok"]]
    return {
        "schema": PLOTS_VALIDATION_SCHEMA,
        "valid": bool(checks) and not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "issues": [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed],
        "files": png_names,
        "expected": list(PLOT_FILENAMES),
    }


def render_plots(artifacts: str | Path, out: str | Path, dpi: int = 110) -> list[str]:
    """Render the five PNG figures with matplotlib (imported lazily)."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt  # noqa: E402

    artifacts_dir = Path(artifacts)
    out_dir = Path(out)
    out_dir.mkdir(parents=True, exist_ok=True)

    summary = load_json(artifacts_dir / "warehouse_summary.json", {})
    queries_doc = load_json(artifacts_dir / "queries_results.json", {"queries": []})
    benchmark = load_json(artifacts_dir / "benchmark.json", {})
    queries = queries_doc.get("queries") or []

    written: list[str] = []
    plt.rcParams.update({"axes.grid": True, "grid.alpha": 0.3, "font.size": 10})

    def save(fig, path: Path) -> None:
        fig.tight_layout()
        fig.savefig(path, dpi=dpi)
        plt.close(fig)
        written.append(path.name)

    # 1) Daily activity: measures bars + average temperature line
    daily = query_as_dicts(queries, "daily_overview")
    if daily:
        days = [str(r["dt"]) for r in daily]
        fig, ax1 = plt.subplots(figsize=(8, 4.2))
        ax1.bar(days, [r["measures"] or 0 for r in daily], color="#2563eb", alpha=0.75, label="Mesures")
        ax1.set_xlabel("Date")
        ax1.set_ylabel("Mesures", color="#2563eb")
        ax1.tick_params(axis="y", labelcolor="#2563eb")
        ax1.set_title("Activité quotidienne : volume de mesures et température moyenne")
        ax2 = ax1.twinx()
        ax2.plot(days, [r["avg_temperature"] or 0 for r in daily], color="#dc2626", marker="o", linewidth=2, label="Temp. moyenne (°C)")
        ax2.set_ylabel("Température moyenne (°C)", color="#dc2626")
        ax2.tick_params(axis="y", labelcolor="#dc2626")
        ax2.grid(False)
        fig.legend(loc="upper right", bbox_to_anchor=(0.92, 0.88))
        save(fig, out_dir / "daily_activity.png")

    # 2) Threshold exceedances per day
    thr = query_as_dicts(queries, "threshold_exceedance")
    if thr:
        days = [str(r["dt"]) for r in thr]
        x = range(len(days))
        width = 0.25
        fig, ax = plt.subplots(figsize=(8, 4.2))
        ax.bar([i - width for i in x], [r["high_temperature"] or 0 for r in thr], width, label="Température > 85 °C", color="#ef4444")
        ax.bar(list(x), [r["high_vibration"] or 0 for r in thr], width, label="Vibration > 7 mm/s", color="#f59e0b")
        ax.bar([i + width for i in x], [r["low_pressure"] or 0 for r in thr], width, label="Pression < 3,2 bar", color="#0ea5e9")
        ax.set_xticks(list(x))
        ax.set_xticklabels(days)
        ax.set_ylabel("Mesures au-dessus du seuil")
        ax.set_title("Dépassements de seuils par jour")
        ax.legend()
        save(fig, out_dir / "threshold_exceedance.png")

    # 3) Hourly profile
    hourly = query_as_dicts(queries, "hourly_failure_profile")
    if hourly:
        hours = [int(r["hour_of_day"]) for r in hourly]
        fig, ax1 = plt.subplots(figsize=(9, 4.2))
        ax1.bar(hours, [r["failure_measures"] or 0 for r in hourly], color="#dc2626", alpha=0.75, label="Mesures en panne")
        ax1.set_xlabel("Heure de la journée")
        ax1.set_ylabel("Mesures en panne", color="#dc2626")
        ax1.set_xticks(hours)
        ax1.set_title("Profil horaire : pannes et température moyenne")
        ax2 = ax1.twinx()
        ax2.plot(hours, [r["avg_temperature"] or 0 for r in hourly], color="#1d4ed8", marker="o", linewidth=1.6, label="Temp. moyenne (°C)")
        ax2.set_ylabel("Température moyenne (°C)", color="#1d4ed8")
        ax2.grid(False)
        fig.legend(loc="upper right", bbox_to_anchor=(0.92, 0.88))
        save(fig, out_dir / "hourly_failure_profile.png")

    # 4) Benchmark latency
    formats = benchmark.get("formats") or []
    if formats:
        labels = [f["label"] for f in formats]
        full = [f["full_scan"]["median_ms"] for f in formats]
        day = [f["filtered_day"]["median_ms"] for f in formats]
        x = range(len(labels))
        width = 0.36
        fig, ax = plt.subplots(figsize=(8, 4.2))
        bars1 = ax.bar([i - width / 2 for i in x], full, width, label="Full scan (toutes lignes)", color="#2563eb")
        bars2 = ax.bar([i + width / 2 for i in x], day, width, label=f"Jour filtré ({benchmark.get('dataset', {}).get('filtered_dt', '')})", color="#14b8a6")
        ax.set_xticks(list(x))
        ax.set_xticklabels(labels)
        ax.set_ylabel("Temps médian (ms)")
        ax.set_title("Benchmark Spark SQL : latence par format de stockage")
        ax.legend()
        for bars in (bars1, bars2):
            for bar in bars:
                height = bar.get_height()
                ax.annotate(f"{height:.0f}", (bar.get_x() + bar.get_width() / 2, height), ha="center", va="bottom", fontsize=8)
        save(fig, out_dir / "benchmark_latency.png")

        # 5) Benchmark storage
        sizes = [f["storage_kb"] for f in formats]
        fig, ax = plt.subplots(figsize=(7, 4.0))
        colors = ["#64748b", "#2563eb", "#14b8a6"][: len(labels)]
        bars = ax.bar(labels, sizes, color=colors)
        ax.set_ylabel("Taille sur disque (Ko)")
        ax.set_title("Empreinte disque : CSV vs Parquet vs Parquet partitionné")
        for bar, size in zip(bars, sizes):
            ax.annotate(f"{size:.0f} Ko", (bar.get_x() + bar.get_width() / 2, size), ha="center", va="bottom", fontsize=8)
        save(fig, out_dir / "benchmark_storage.png")

    return written


def main() -> int:
    args = parse_args()
    artifacts = Path(args.artifacts)
    out = Path(args.output_dir)
    summary = load_json(artifacts / "warehouse_summary.json", {})
    written = render_plots(artifacts, out, dpi=args.dpi)
    meta = plot_meta(written, generated_at=str(summary.get("generated_at", "")))
    (out / "plots_meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"[plots] {len(written)} graphiques écrits dans {out}: {', '.join(written)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
