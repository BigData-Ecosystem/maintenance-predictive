#!/usr/bin/env python3
"""Local/CI equivalent of the Pig + MapReduce batch and artifact exporter.

Production path: Pig (Docker) writes /projet/clean and /projet/stats.
This script provides a deterministic local path used by tests and demo
artifacts when the Hadoop cluster is not running.  It applies the exact same
cleaning rules as pig/clean.pig and streams rows through mapper.py/reducer.py.
"""
from __future__ import annotations

import argparse
import csv
import glob
import io
import json
import subprocess
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ["machine_id", "event_time", "temperature", "vibration", "pression", "panne"]
STATS_COLUMNS = [
    "machine_id", "date", "rows", "temp_min", "temp_max", "temp_mean",
    "vib_min", "vib_max", "vib_mean", "pressure_min", "pressure_max",
    "pressure_mean", "panne_count", "panne_rate",
]


def read_raw(input_path: Path) -> pd.DataFrame:
    files = sorted(glob.glob(str(input_path / "*.csv"))) if input_path.is_dir() else [str(input_path)]
    frames = []
    for f in files:
        df = pd.read_csv(f, dtype={"machine_id": "string", "event_time": "string"})
        frames.append(df)
    if not frames:
        return pd.DataFrame(columns=SCHEMA)
    return pd.concat(frames, ignore_index=True)


def clean(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    raw_rows = len(df)

    def is_header(r):
        return str(r.get("machine_id")) == "machine_id"

    # Emulate pig/clean.pig exactly: drop header, null/malformed ids and times
    mid = df["machine_id"].astype("string")
    evt = df["event_time"].astype("string")
    not_header = df[
        df["machine_id"].notna()
        & (mid != "machine_id")
        & mid.str.match(r"^M[0-9]+$")
        & df["event_time"].notna()
        & (evt.str.len() >= 19)
        & evt.str.match(r"^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}")
    ].copy()
    for c in ["temperature", "vibration", "pression", "panne"]:
        not_header[c] = pd.to_numeric(not_header[c], errors="coerce")

    valid = not_header[
        not_header["temperature"].notna()
        & not_header["vibration"].notna()
        & not_header["pression"].notna()
        & not_header["panne"].notna()
        & not_header["temperature"].between(-20, 200)
        & not_header["vibration"].between(0, 100)
        & not_header["pression"].between(0, 20)
        & not_header["panne"].isin([0, 1])
    ].copy()
    valid["panne"] = valid["panne"].astype(int)
    valid_rows = len(valid)
    dedup = valid.drop_duplicates().reset_index(drop=True)
    clean_rows = len(dedup)
    summary = {
        "raw_rows": int(raw_rows),
        "valid_rows": int(valid_rows),
        "clean_rows": int(clean_rows),
        "invalid_rows_removed": int(raw_rows - valid_rows),
        "duplicates_removed": int(valid_rows - clean_rows),
        "removed_rows_total": int(raw_rows - clean_rows),
        "clean_rate": round(clean_rows / raw_rows, 6) if raw_rows else 0.0,
    }
    return dedup[SCHEMA], summary


def run_hadoop_streaming_local(df: pd.DataFrame) -> pd.DataFrame:
    mapper = ROOT / "mapreduce" / "mapper.py"
    reducer = ROOT / "mapreduce" / "reducer.py"
    text = df.to_csv(index=False, header=False)
    mapped = subprocess.run(
        [sys.executable, str(mapper)], input=text, text=True, capture_output=True, check=True
    ).stdout
    # Hadoop sorts by key before shuffle
    lines = sorted(line for line in mapped.splitlines() if line.strip())
    reduced = subprocess.run(
        [sys.executable, str(reducer)], input="\n".join(lines) + "\n", text=True, capture_output=True, check=True
    ).stdout
    rows = [line.split(",") for line in reduced.splitlines() if line.strip()]
    out = pd.DataFrame(rows, columns=STATS_COLUMNS)
    for c in STATS_COLUMNS[2:]:
        out[c] = pd.to_numeric(out[c])
    return out


def build_summary(stats: pd.DataFrame, cleaning: dict) -> dict:
    if stats.empty:
        return {
            "cleaning": cleaning,
            "total_machine_days": 0,
            "machines": 0,
            "days": 0,
            "panne_count": 0,
            "worst_machine": None,
            "daily": [],
        }
    by_machine = stats.groupby("machine_id", as_index=False).agg(
        panne_count=("panne_count", "sum"),
        temp_mean=("temp_mean", "mean"),
        temp_max=("temp_max", "max"),
        vib_mean=("vib_mean", "mean"),
        vib_max=("vib_max", "max"),
        pressure_mean=("pressure_mean", "mean"),
        pressure_min=("pressure_min", "min"),
        rows=("rows", "sum"),
    )
    worst = by_machine.sort_values(["panne_count", "temp_max"], ascending=False).iloc[0].to_dict()
    daily = (
        stats.groupby("date", as_index=False)
        .agg(
            rows=("rows", "sum"),
            panne_count=("panne_count", "sum"),
            temp_mean=("temp_mean", "mean"),
            vib_mean=("vib_mean", "mean"),
            pressure_mean=("pressure_mean", "mean"),
        )
        .to_dict(orient="records")
    )
    return {
        "cleaning": cleaning,
        "total_machine_days": int(len(stats)),
        "machines": int(stats["machine_id"].nunique()),
        "days": int(stats["date"].nunique()),
        "panne_count": int(stats["panne_count"].sum()),
        "rows": int(stats["rows"].sum()),
        "worst_machine": {k: (v.item() if hasattr(v, "item") else v) for k, v in worst.items()},
        "daily": daily,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="data/sample/raw")
    ap.add_argument("--artifacts", default="data/artifacts")
    ap.add_argument("--clean-out", default="data/runtime/local_clean/clean.csv")
    ap.add_argument("--stats-out", default="data/runtime/local_stats/stats.csv")
    args = ap.parse_args()

    art = Path(args.artifacts)
    art.mkdir(parents=True, exist_ok=True)
    raw = read_raw(Path(args.input))
    clean_df, cleaning = clean(raw)
    clean_path = Path(args.clean_out)
    clean_path.parent.mkdir(parents=True, exist_ok=True)
    clean_df.to_csv(clean_path, index=False)
    stats = run_hadoop_streaming_local(clean_df)
    stats_path = Path(args.stats_out)
    stats_path.parent.mkdir(parents=True, exist_ok=True)
    stats.to_csv(stats_path, index=False)

    summary = build_summary(stats, cleaning)
    stats.to_json(art / "daily_stats.json", orient="records", indent=2)
    stats.to_csv(art / "daily_stats.csv", index=False)
    (art / "cleaning_summary.json").write_text(json.dumps(cleaning, indent=2), encoding="utf-8")
    (art / "batch_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"[local-batch] raw={cleaning['raw_rows']:,} clean={cleaning['clean_rows']:,} "
          f"stats_rows={len(stats)} -> {art}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
