#!/usr/bin/env python3
"""Profile Dataset #1 (Kaggle) and produce generator/profile metadata.

Usage:
    python3 generator/profile_dataset.py /path/to/smart_manufacturing_data.csv \
        --output generator/dataset1_profile.json
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd


def q(series: pd.Series, p: float) -> float:
    return float(series.quantile(p).round(3))


def build_profile(csv_path: str) -> dict:
    df = pd.read_csv(csv_path)
    out = {
        "source_dataset": "ziya07/smart-manufacturing-iot-cloud-monitoring-dataset",
        "source_url": "https://www.kaggle.com/datasets/ziya07/smart-manufacturing-iot-cloud-monitoring-dataset",
        "license": "CC0: Public Domain",
        "rows": int(len(df)),
        "machines": int(df["machine_id"].nunique()) if "machine_id" in df else None,
        "columns": list(df.columns),
        "time_range": {
            "start": str(df["timestamp"].min()),
            "end": str(df["timestamp"].max()),
        },
        "label_distribution": {
            "maintenance_required_1": int((df["maintenance_required"] == 1).sum()),
            "maintenance_required_0": int((df["maintenance_required"] == 0).sum()),
            "maintenance_required_rate": round(float((df["maintenance_required"] == 1).mean()), 4),
            "failure_type_counts": {str(k): int(v) for k, v in df["failure_type"].value_counts().items()},
        },
        "sensor_stats": {},
        "why_not_direct_copy": (
            "Dataset #1 fournit le schema (timestamp, machine_id, temperature, vibration, pressure, "
            "libelles de panne) et les types de pannes, mais ses plages de vibration (mediane ~50, "
            "valeurs negatives) et sa cadence irreguliere (~35 min de mediane) ne correspondent pas "
            "a l'usine du projet (vibration ~2 mm/s, mesure toutes les 10 s, 7 jours)."
        ),
        "calibration_for_project": {
            "normal_ranges": {
                "temperature_c": {"mean": 60.0, "std": 3.0, "noise_std": 1.1},
                "vibration_mm_s": {"mean": 2.0, "std": 0.15, "noise_std": 0.07},
                "pression_bar": {"mean": 5.0, "std": 0.12, "noise_std": 0.055},
            },
            "degradation": {
                "ramp": "1 a 4 heures avant la panne",
                "temperature_increase_c": [22.0, 38.0],
                "vibration_increase_mm_s": [4.5, 7.5],
                "pressure_drop_bar": [1.6, 2.4],
            },
            "failure_duration": "30 min a 2 heures (panne=1)",
            "alert_thresholds": {
                "temperature_avg_c": 85,
                "vibration_mm_s": 7,
                "pressure_low_bar": 3.2,
            },
        },
    }
    for col in ["temperature", "vibration", "pressure"]:
        if col in df:
            s = pd.to_numeric(df[col], errors="coerce")
            out["sensor_stats"][col] = {
                "min": float(s.min()),
                "p05": q(s, 0.05),
                "p50": q(s, 0.50),
                "p95": q(s, 0.95),
                "max": float(s.max()),
                "mean": round(float(s.mean()), 3),
                "std": round(float(s.std()), 3),
            }
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("csv", nargs="?", help="Chemin vers smart_manufacturing_data.csv (Dataset #1)")
    ap.add_argument("--output", default="generator/dataset1_profile.json")
    args = ap.parse_args()
    if not args.csv:
        ap.error("fournir le CSV de Dataset #1 ou utiliser le profil deja genere")
    profile = build_profile(args.csv)
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(profile, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Profil écrit: {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
