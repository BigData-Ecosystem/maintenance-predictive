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


def profile_summary(profile: dict) -> dict:
    """Compact view of what the profile says was calibrated and why."""
    calibration = profile.get("calibration_for_project") if isinstance(profile.get("calibration_for_project"), dict) else {}
    return {
        "source_dataset": profile.get("source_dataset", ""),
        "rows": profile.get("rows", 0),
        "machines": profile.get("machines", 0),
        "columns": list(profile.get("columns") or []),
        "sensors": sorted((profile.get("sensor_stats") or {}).keys()),
        "label_distribution": profile.get("label_distribution", {}),
        "calibrated_normal_ranges": calibration.get("normal_ranges", {}),
        "why_not_direct_copy": profile.get("why_not_direct_copy", ""),
    }


def validate_profile(profile: dict) -> dict:
    """Validate the structural calibration contract of dataset1_profile.json."""
    checks: list[dict] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    rows = int(profile.get("rows", 0) or 0)
    machines = int(profile.get("machines", 0) or 0)
    columns = [str(c) for c in profile.get("columns") or []]
    check("rows.positive", rows > 0, f"rows={rows}")
    check("machines.positive", machines > 0, f"machines={machines}")
    required_cols = {"machine_id", "temperature", "vibration", "maintenance_required"}
    check("columns.required_present", required_cols <= set(columns), f"columns={columns}")

    distribution = profile.get("label_distribution") if isinstance(profile.get("label_distribution"), dict) else {}
    positives = int(distribution.get("maintenance_required_1", 0) or 0)
    negatives = int(distribution.get("maintenance_required_0", 0) or 0)
    check(
        "label_distribution.counts_match_rows",
        rows > 0 and positives + negatives == rows,
        f"{positives}+{negatives} vs {rows}",
    )
    check(
        "label_distribution.rate_consistent",
        rows > 0 and abs(float(distribution.get("maintenance_required_rate", 0) or 0) - positives / rows) < 1e-3,
        f"rate={distribution.get('maintenance_required_rate')}",
    )

    sensor_stats = profile.get("sensor_stats") if isinstance(profile.get("sensor_stats"), dict) else {}
    for sensor in ("temperature", "vibration", "pressure"):
        stats = sensor_stats.get(sensor)
        if not isinstance(stats, dict):
            check(f"sensor_stats.{sensor}.present", False, "absent")
            continue
        ordered = all(
            stats.get(a) is not None and stats.get(b) is not None and float(stats[a]) <= float(stats[b])
            for a, b in (("min", "p05"), ("p05", "p50"), ("p50", "p95"), ("p95", "max"))
        )
        check(f"sensor_stats.{sensor}.ordered", ordered, f"stats={stats}")

    calibration = profile.get("calibration_for_project")
    check("calibration_for_project.present", isinstance(calibration, dict) and bool(calibration))
    if isinstance(calibration, dict):
        normal_ranges = calibration.get("normal_ranges") if isinstance(calibration.get("normal_ranges"), dict) else {}
        check(
            "calibration.normal_ranges.present",
            {"temperature_c", "vibration_mm_s", "pression_bar"} <= set(normal_ranges),
            f"keys={sorted(normal_ranges)}",
        )
        degradation = calibration.get("degradation") if isinstance(calibration.get("degradation"), dict) else {}
        check(
            "calibration.degradation.present",
            {"ramp", "temperature_increase_c", "vibration_increase_mm_s", "pressure_drop_bar"} <= set(degradation),
            f"keys={sorted(degradation)}",
        )
        thresholds = calibration.get("alert_thresholds") if isinstance(calibration.get("alert_thresholds"), dict) else {}
        check(
            "calibration.alert_thresholds.present",
            {"temperature_avg_c", "vibration_mm_s", "pressure_low_bar"} <= set(thresholds),
            f"keys={sorted(thresholds)}",
        )
    check("why_not_direct_copy.present", bool(str(profile.get("why_not_direct_copy", "")).strip()))

    failed = [c for c in checks if not c["ok"]]
    return {
        "valid": bool(checks) and not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "failed": failed,
        "summary": profile_summary(profile),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("csv", nargs="?", help="Chemin vers smart_manufacturing_data.csv (Dataset #1)")
    ap.add_argument("--output", default="generator/dataset1_profile.json")
    ap.add_argument("--validate", metavar="PROFILE_JSON", default="",
                    help="valider un profil déjà généré sans CSV source")
    ap.add_argument("--report", default="", help="écrire le rapport de validation JSON")
    args = ap.parse_args()
    if args.validate:
        profile = json.loads(Path(args.validate).read_text(encoding="utf-8"))
        report = validate_profile(profile)
        if args.report:
            out = Path(args.report)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0 if report["valid"] else 3
    if not args.csv:
        ap.error("fournir le CSV de Dataset #1 ou utiliser --validate sur le profil déjà généré")
    profile = build_profile(args.csv)
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(profile, indent=2, ensure_ascii=False), encoding="utf-8")
    report = validate_profile(profile)
    if args.report:
        report_path = Path(args.report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Profil écrit: {out} (calibration valide={report['valid']})")
    return 0 if report["valid"] else 3


if __name__ == "__main__":
    raise SystemExit(main())
