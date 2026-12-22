#!/usr/bin/env python3
"""Transforme les sorties HDFS (comptages Pig + part-* MapReduce) en artefacts JSON."""
from __future__ import annotations

import argparse
import glob
import json
from pathlib import Path

import pandas as pd

from local_pipeline import STATS_COLUMNS, build_summary


def read_count(path_glob: str) -> int:
    files = sorted(glob.glob(path_glob))
    if not files:
        return 0
    text = Path(files[0]).read_text(encoding="utf-8", errors="ignore").strip().splitlines()
    if not text:
        return 0
    return int(float(text[0].split(",")[0].strip()))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--export-dir", default="data/runtime/hdfs_export")
    ap.add_argument("--artifacts", default="data/artifacts")
    args = ap.parse_args()
    export = Path(args.export_dir)
    art = Path(args.artifacts)
    art.mkdir(parents=True, exist_ok=True)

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
    print(f"[export-batch] raw={raw_rows} clean={clean_rows} stats_rows={len(stats)} -> {art}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
