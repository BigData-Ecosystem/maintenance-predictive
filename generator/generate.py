#!/usr/bin/env python3
"""Generate the historical CSV dataset for the predictive-maintenance project.

Example (full project target: 200 machines * 7 days * 10 s = 12,096,000 rows):
    python3 generator/generate.py --machines 200 --days 7 --interval 10 \
        --output data/raw --mode full --summary data/artifacts/generator_summary.json

Example (small development sample):
    python3 generator/generate.py --machines 12 --days 2 --interval 60 \
        --output data/sample/raw --mode sample --ensure-failures
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from simulator import (  # noqa: E402
    NOISE_STD,
    RAMP_DELTA,
    RAMP_DURATION_SECONDS,
    FAILURE_DURATION_SECONDS,
    SCHEMA,
    aggregate_calibration,
    build_machine_profile,
    calibration_checks,
    calibration_stats,
    simulate_segment,
)

ON_TIME_FMT = "%Y-%m-%d %H:%M:%S"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Générateur de mesures de maintenance prédictive")
    p.add_argument("--machines", type=int, default=200)
    p.add_argument("--days", type=int, default=7)
    p.add_argument("--interval", type=int, default=10, help="secondes entre deux mesures")
    p.add_argument("--output", default="data/raw")
    p.add_argument("--summary", default="data/artifacts/generator_summary.json")
    p.add_argument("--start-time", default="2026-12-22 00:00:00")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--mode", choices=["full", "sample"], default="full")
    p.add_argument("--failure-rate", type=float, default=0.15,
                   help="probabilité qu'une machine tombe en panne un jour donné")
    p.add_argument("--duplicate-rate", type=float, default=0.005)
    p.add_argument("--missing-rate", type=float, default=0.004,
                   help="proportion de cellules capteur manquantes")
    p.add_argument("--ensure-failures", action="store_true",
                   help="garantit au moins une panne par machine (utile pour les échantillons)")
    p.add_argument("--no-shuffle", action="store_true",
                   help="ne pas mélanger les lignes d'une journée")
    p.add_argument("--chunk-machines", type=int, default=50)
    return p.parse_args()


def main() -> int:
    args = parse_args()
    out_dir = Path(args.output)
    out_dir.mkdir(parents=True, exist_ok=True)

    start_epoch = float(pd.Timestamp(args.start_time).timestamp())
    interval = args.interval
    days = args.days
    machines = args.machines
    n_per_day = int(86400 // interval)
    expected_rows = machines * days * n_per_day

    print(f"[generate] mode={args.mode} machines={machines} days={days} "
          f"interval={interval}s expected_rows={expected_rows:,} -> {out_dir}")

    profiles = [
        build_machine_profile(
            i,
            start_epoch=start_epoch,
            days=days,
            interval_seconds=interval,
            seed=args.seed,
            failure_rate_per_day=args.failure_rate,
            ensure_failures=args.ensure_failures,
        )
        for i in range(machines)
    ]

    failure_events = sum(len(p.failures) for p in profiles)
    files_info = {}
    total_rows = 0
    positive_panne_rows = 0
    duplicates_injected = 0
    missing_cells_injected = 0
    daily_calibration = []
    t0 = time.time()

    for day in range(days):
        day_start = start_epoch + day * 86400.0
        day_end = min(day_start + 86400.0, start_epoch + days * 86400.0)
        frames = []
        rng_day = np.random.default_rng(args.seed * 100 + day)
        for chunk_start in range(0, machines, args.chunk_machines):
            chunk = profiles[chunk_start:chunk_start + args.chunk_machines]
            for profile in chunk:
                frames.append(
                    simulate_segment(
                        profile,
                        day_start,
                        day_end,
                        interval,
                        np.random.default_rng(args.seed + (day + 1) * 100003 + int(profile.machine_id[1:])),
                    )
                )
        df = pd.concat(frames, ignore_index=True)

        # 1) Doublons exacts
        if args.duplicate_rate > 0:
            n_dup = int(round(len(df) * args.duplicate_rate))
            if n_dup:
                dup_idx = rng_day.choice(len(df), size=n_dup, replace=True)
                duplicates = df.iloc[dup_idx].copy()
                df = pd.concat([df, duplicates], ignore_index=True)
                duplicates_injected += n_dup

        # 2) Valeurs manquantes (cellules capteur -> NaN, écrites vides en CSV)
        if args.missing_rate > 0:
            sensor_cols = ["temperature", "vibration", "pression"]
            for col in sensor_cols:
                mask = rng_day.random(len(df)) < args.missing_rate
                n_missing = int(mask.sum())
                if n_missing:
                    df.loc[mask, col] = np.nan
                    missing_cells_injected += n_missing
            # rare missing timestamps / machine ids, to test Pig null handling
            essential_mask = rng_day.random(len(df)) < args.missing_rate / 10.0
            if essential_mask.any():
                df.loc[essential_mask, "event_time"] = None
                missing_cells_injected += int(essential_mask.sum())

        # 3) Ordre non chronologique (les lignes d'une journée sont mélangées)
        if not args.no_shuffle:
            df = df.sample(frac=1.0, random_state=args.seed + day).reset_index(drop=True)

        # normalize dtypes before writing
        df["panne"] = df["panne"].astype("int64")
        day_file = out_dir / f"raw_{day + 1:02d}.csv"
        df.to_csv(day_file, index=False, columns=SCHEMA, na_rep="", float_format="%.3f")
        size = day_file.stat().st_size
        day_calibration = calibration_stats(df)
        daily_calibration.append(day_calibration)
        files_info[day_file.name] = {
            "rows_including_duplicates": int(len(df)),
            "bytes": int(size),
            "sha256": sha256_file(day_file),
            "date": str(pd.to_datetime(day_start, unit="s").date()),
            "failure_rows": int(day_calibration["failure_rows"]),
        }
        total_rows += len(df)
        positive_panne_rows += int((df["panne"] == 1).sum())
        print(f"  day {day + 1}/{days}: {len(df):,} rows, {size / 1e6:.1f} MB -> {day_file.name}")

    calibration_observed = aggregate_calibration(daily_calibration)
    calibration = {
        "observed": calibration_observed,
        **calibration_checks(calibration_observed),
        "per_day": [
            {
                "date": str(pd.to_datetime(start_epoch + i * 86400.0, unit="s").date()),
                "rows": day["rows"],
                "failure_rows": day["failure_rows"],
                "normal": {s: v.get("mean") for s, v in day["normal"].items()},
                "failure": {s: v.get("mean") for s, v in day["failure"].items()},
            }
            for i, day in enumerate(daily_calibration)
        ],
    }

    summary = {
        "mode": args.mode,
        "schema": SCHEMA,
        "source_dataset": "ziya07/smart-manufacturing-iot-cloud-monitoring-dataset",
        "machines": machines,
        "days": days,
        "interval_seconds": interval,
        "start_time": args.start_time,
        "expected_base_rows": expected_rows,
        "rows_total": int(total_rows),
        "target_full_rows": 200 * 7 * 86400 // 10,
        "failure_events": int(failure_events),
        "positive_panne_rows": int(positive_panne_rows),
        "duplicates_injected": int(duplicates_injected),
        "missing_cells_injected": int(missing_cells_injected),
        "duplicate_rate": args.duplicate_rate,
        "missing_rate": args.missing_rate,
        "failure_rate_per_machine_day": args.failure_rate,
        "ensure_failures": bool(args.ensure_failures),
        "seed": args.seed,
        "generation_seconds": round(time.time() - t0, 2),
        "files": files_info,
        "baseline": {
            "temperature": {"normal_mean_c": 60.0, "noise_std": NOISE_STD["temperature"]},
            "vibration": {"normal_mean_mm_s": 2.0, "noise_std": NOISE_STD["vibration"]},
            "pression": {"normal_mean_bar": 5.0, "noise_std": NOISE_STD["pression"]},
        },
        "calibration": calibration,
        "degradation": {
            "ramp_duration_seconds": list(RAMP_DURATION_SECONDS),
            "failure_duration_seconds": list(FAILURE_DURATION_SECONDS),
            "delta_ranges": {k: list(v) for k, v in RAMP_DELTA.items()},
            "description": "Température et vibration montent progressivement, pression baisse, 1 à 4 h avant la panne",
        },
        "pull_request_label_definition": "panne commence dans les 30 prochaines minutes (hors lignes déjà en panne)",
    }

    summary_path = Path(args.summary)
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"[generate] terminé en {summary['generation_seconds']}s — "
          f"{total_rows:,} lignes, {failure_events} pannes, résumé: {summary_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
