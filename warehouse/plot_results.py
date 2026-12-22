#!/usr/bin/env python3
"""Generate PNG figures from warehouse artifacts (matplotlib, no Spark needed).

Reads data/artifacts/warehouse_summary.json, queries_results.json and
benchmark.json, then writes figures to data/artifacts/plots/.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Graphiques de l'entrepôt et du benchmark")
    p.add_argument("--artifacts", default="data/artifacts")
    p.add_argument("--output-dir", default="data/artifacts/plots")
    p.add_argument("--dpi", type=int, default=110)
    return p.parse_args()


def load_json(path: Path, default):
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return default


def query_as_dicts(queries: list[dict], name: str) -> list[dict]:
    for q in queries:
        if q.get("name") == name:
            cols = q.get("columns") or []
            return [dict(zip(cols, row)) for row in q.get("rows") or []]
    return []


def save(fig, path: Path, written: list[str]) -> None:
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    written.append(path.name)


def main() -> int:
    args = parse_args()
    artifacts = Path(args.artifacts)
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)

    summary = load_json(artifacts / "warehouse_summary.json", {})
    queries_doc = load_json(artifacts / "queries_results.json", {"queries": []})
    benchmark = load_json(artifacts / "benchmark.json", {})
    queries = queries_doc.get("queries") or []

    written: list[str] = []
    plt.rcParams.update({"axes.grid": True, "grid.alpha": 0.3, "font.size": 10})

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
        save(fig, out / "daily_activity.png", written)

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
        save(fig, out / "threshold_exceedance.png", written)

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
        save(fig, out / "hourly_failure_profile.png", written)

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
        save(fig, out / "benchmark_latency.png", written)

        # 5) Benchmark storage
        sizes = [f["storage_kb"] for f in formats]
        fig, ax = plt.subplots(figsize=(7, 4.0))
        colors = ["#64748b", "#2563eb", "#14b8a6"][: len(labels)]
        bars = ax.bar(labels, sizes, color=colors)
        ax.set_ylabel("Taille sur disque (Ko)")
        ax.set_title("Empreinte disque : CSV vs Parquet vs Parquet partitionné")
        for bar, size in zip(bars, sizes):
            ax.annotate(f"{size:.0f} Ko", (bar.get_x() + bar.get_width() / 2, size), ha="center", va="bottom", fontsize=8)
        save(fig, out / "benchmark_storage.png", written)

    meta = {
        "generated_at": summary.get("generated_at", ""),
        "files": [
            {
                "name": name,
                "title": {
                    "daily_activity.png": "Activité quotidienne",
                    "threshold_exceedance.png": "Dépassements de seuils",
                    "hourly_failure_profile.png": "Profil horaire des pannes",
                    "benchmark_latency.png": "Latence du benchmark",
                    "benchmark_storage.png": "Empreinte disque",
                }.get(name, name),
            }
            for name in written
        ],
    }
    (out / "plots_meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"[plots] {len(written)} graphiques écrits dans {out}: {', '.join(written)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
