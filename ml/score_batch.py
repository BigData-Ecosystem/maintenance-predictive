#!/usr/bin/env python3
"""Yassmine — V2 peer slice: Spark batch scoring with the saved PipelineModel.

Reuses the exact 30-minute feature contract from ``ml/features.py`` and the
trained ``PipelineModel`` persisted by ``ml/spark_ml.py`` to score cleaned
measurements offline.  Pure-Python helpers (record normalization, risk levels,
feature-contract checks and summaries) do not import PySpark and are covered by
unit tests; the Spark entry point imports PySpark lazily so CLI ``--help`` and
helper tests work without a local Spark installation.

Usage:
  spark-submit --master local[2] ml/score_batch.py \
      --input data/clean --model-path models/random_forest \
      --artifacts data/artifacts --limit 500
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

FEATURE_COLS = [
    f"{sensor}_{stat}_30m"
    for sensor in ("temperature", "vibration", "pression")
    for stat in ("mean", "std", "max", "range")
]
RISK_LEVELS = ("élevé", "moyen", "faible")
RISK_THRESHOLDS = {"élevé": 0.7, "moyen": 0.4}
DEFAULT_THRESHOLD = 0.5
BATCH_SCHEMA = "maintenance-predictive.batch-scoring/v1"


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return default
    return result if math.isfinite(result) else default


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def risk_level(probability: float) -> str:
    """Map a probability to the agreed risk bands (élevé >= 0.7, moyen >= 0.4)."""
    prob = _to_float(probability)
    if prob >= RISK_THRESHOLDS["élevé"]:
        return "élevé"
    if prob >= RISK_THRESHOLDS["moyen"]:
        return "moyen"
    return "faible"


def probability_from_vector(value: Any) -> float:
    """Extract P(class=1) from a Spark ML probability vector safely."""
    if value is None:
        return 0.0
    if hasattr(value, "toArray"):
        try:
            value = value.toArray()
        except Exception:
            return 0.0
    try:
        prob = float(value[1])
    except (TypeError, ValueError, IndexError, KeyError):
        return 0.0
    if not math.isfinite(prob):
        return 0.0
    return round(min(max(prob, 0.0), 1.0), 6)


def validate_feature_contract(
    manifest: Any,
    expected_features: list[str] | None = None,
) -> list[str]:
    """Return human-readable issues if a model manifest disagrees with the contract."""
    expected = list(expected_features or FEATURE_COLS)
    issues: list[str] = []
    if not isinstance(manifest, dict) or not manifest:
        return ["model_manifest.json absent ou invalide"]
    contract = manifest.get("feature_contract")
    if not isinstance(contract, dict):
        issues.append("feature_contract absent")
        return issues
    features = contract.get("features")
    if not isinstance(features, list) or not features:
        issues.append("feature_contract.features absent")
    elif [str(f) for f in features] != expected:
        issues.append(
            f"features différentes du contrat batch ({len(features)} vs {len(expected)})"
        )
    count = contract.get("feature_count")
    if count is not None and _to_int(count) != len(expected):
        issues.append(f"feature_count={count} != {len(expected)}")
    label = manifest.get("label") if isinstance(manifest.get("label"), dict) else {}
    horizon = label.get("horizon_minutes")
    if horizon is not None and _to_int(horizon) != 30:
        issues.append(f"horizon_minutes={horizon} != 30")
    return issues


def _iso(value: Any) -> str:
    if value is None:
        return ""
    if hasattr(value, "strftime"):
        try:
            return value.strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            pass
    return str(value)


def make_prediction_record(
    machine_id: Any,
    window_start: Any,
    window_end: Any,
    probability: Any,
    count: Any = 0,
    prediction: Any = None,
    actual_label: Any = None,
    threshold: float = DEFAULT_THRESHOLD,
    source: str = "spark-mllib-batch",
) -> dict[str, Any]:
    """Normalize one batch prediction row to the shared API artifact shape."""
    prob = round(min(max(_to_float(probability), 0.0), 1.0), 4)
    if prediction is None:
        pred = 1 if prob >= float(threshold) else 0
    else:
        pred = _to_int(prediction, 1 if prob >= float(threshold) else 0)
    start = _iso(window_start)
    end = _iso(window_end)
    end_ms = 0
    if end:
        try:
            end_ms = int(datetime.strptime(end, "%Y-%m-%d %H:%M:%S").timestamp() * 1000)
        except ValueError:
            end_ms = 0
    record: dict[str, Any] = {
        "key": f"{str(machine_id)}#{end_ms}",
        "machine_id": str(machine_id),
        "window_start": start,
        "window_end": end,
        "probability": prob,
        "prediction": int(pred),
        "risk_level": risk_level(prob),
        "count": max(0, _to_int(count)),
        "source": source,
    }
    if actual_label is not None:
        record["actual_label"] = _to_int(actual_label)
    return record


def normalize_prediction_rows(rows: list[dict[str, Any]], threshold: float = DEFAULT_THRESHOLD) -> list[dict[str, Any]]:
    """Normalize and sort records by descending probability then window_end."""
    records = [
        normalize_prediction_row(row, threshold=threshold)
        for row in rows
        if isinstance(row, dict) and row.get("machine_id")
    ]
    records.sort(key=lambda r: (r["probability"], r["window_end"]), reverse=True)
    return records


def normalize_prediction_row(row: dict[str, Any], threshold: float = DEFAULT_THRESHOLD) -> dict[str, Any]:
    base = make_prediction_record(
        row.get("machine_id", ""),
        row.get("window_start", ""),
        row.get("window_end", ""),
        row.get("probability", 0.0),
        count=row.get("count", 0),
        prediction=row.get("prediction"),
        actual_label=row.get("actual_label"),
        threshold=threshold,
        source=str(row.get("source") or "spark-mllib-batch"),
    )
    for extra in ("key",):
        if row.get(extra):
            base[extra] = str(row[extra])
    if row.get("window_end_ms") is not None and row.get("window_start_ms") is not None:
        base["window_start_ms"] = _to_int(row.get("window_start_ms"))
        base["window_end_ms"] = _to_int(row.get("window_end_ms"))
    return base


def summarize_batch_predictions(
    records: list[dict[str, Any]],
    threshold: float = DEFAULT_THRESHOLD,
) -> dict[str, Any]:
    """Aggregate batch scoring output for the API/dashboard contract."""
    by_risk = {level: 0 for level in RISK_LEVELS}
    machines: set[str] = set()
    probabilities: list[float] = []
    predicted_positive = 0
    actual_positive = 0
    confusion = {"tp": 0, "fp": 0, "fn": 0, "tn": 0}
    labelled = 0
    for row in records:
        prob = _to_float(row.get("probability"))
        probabilities.append(prob)
        level = str(row.get("risk_level") or risk_level(prob))
        by_risk[level] = by_risk.get(level, 0) + 1
        if row.get("machine_id"):
            machines.add(str(row["machine_id"]))
        pred = _to_int(row.get("prediction"), 1 if prob >= float(threshold) else 0)
        if pred == 1:
            predicted_positive += 1
        if row.get("actual_label") is not None:
            labelled += 1
            actual = _to_int(row.get("actual_label"))
            if actual == 1:
                actual_positive += 1
            if pred == 1 and actual == 1:
                confusion["tp"] += 1
            elif pred == 1 and actual == 0:
                confusion["fp"] += 1
            elif pred == 0 and actual == 1:
                confusion["fn"] += 1
            else:
                confusion["tn"] += 1

    top = sorted(records, key=lambda r: (_to_float(r.get("probability")), str(r.get("window_end", ""))), reverse=True)[:5]
    ordered = sorted(records, key=lambda r: (_to_float(r.get("probability")), str(r.get("window_end", ""))), reverse=True)
    summary: dict[str, Any] = {
        "total": len(records),
        "machines": len(machines),
        "machine_ids": sorted(machines)[:15],
        "high_risk": by_risk.get("élevé", 0),
        "medium_risk": by_risk.get("moyen", 0),
        "low_risk": by_risk.get("faible", 0),
        "by_risk": by_risk,
        "predicted_positives": predicted_positive,
        "mean_probability": round(sum(probabilities) / len(probabilities), 4) if probabilities else 0.0,
        "max_probability": round(max(probabilities), 4) if probabilities else 0.0,
        "threshold": float(threshold),
        "top_predictions": [
            {
                "machine_id": r.get("machine_id", ""),
                "window_end": r.get("window_end", ""),
                "probability": round(_to_float(r.get("probability")), 4),
                "risk_level": r.get("risk_level") or risk_level(_to_float(r.get("probability"))),
            }
            for r in top
        ],
        "top_prediction": (
            {
                "machine_id": ordered[0].get("machine_id", ""),
                "window_end": ordered[0].get("window_end", ""),
                "probability": round(_to_float(ordered[0].get("probability")), 4),
                "risk_level": ordered[0].get("risk_level") or risk_level(_to_float(ordered[0].get("probability"))),
            }
            if ordered
            else None
        ),
    }
    if labelled:
        summary["actual_positives"] = actual_positive
        summary["confusion_matrix"] = confusion
        summary["accuracy"] = round(
            (confusion["tp"] + confusion["tn"]) / labelled, 6
        ) if labelled else 0.0
        precision = confusion["tp"] / (confusion["tp"] + confusion["fp"]) if (confusion["tp"] + confusion["fp"]) else 0.0
        recall = confusion["tp"] / (confusion["tp"] + confusion["fn"]) if (confusion["tp"] + confusion["fn"]) else 0.0
        summary["precision"] = round(precision, 6)
        summary["recall"] = round(recall, 6)
    return summary


def write_batch_artifacts(
    records: list[dict[str, Any]],
    artifacts_dir: str | Path,
    *,
    threshold: float = DEFAULT_THRESHOLD,
    extra: dict[str, Any] | None = None,
    predictions_name: str = "batch_predictions.json",
    summary_name: str = "batch_scoring_summary.json",
) -> tuple[dict[str, Any], Path, Path]:
    """Persist sorted predictions and a batch summary; returns (summary, paths)."""
    art = Path(artifacts_dir)
    art.mkdir(parents=True, exist_ok=True)
    ordered = normalize_prediction_rows(records, threshold=threshold)
    summary = {
        "schema": BATCH_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "feature_contract": {"features": list(FEATURE_COLS), "feature_count": len(FEATURE_COLS)},
        **summarize_batch_predictions(ordered, threshold=threshold),
        "artifacts": {
            "predictions": predictions_name,
            "summary": summary_name,
        },
    }
    if extra:
        summary.update(extra)
    pred_path = art / predictions_name
    summary_path = art / summary_name
    pred_path.write_text(json.dumps(ordered, indent=2, ensure_ascii=False), encoding="utf-8")
    summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    return summary, pred_path, summary_path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Scoring batch Spark avec PipelineModel sauvegardé")
    p.add_argument("--input", default="/app/data/clean", help="CSV nettoyé (dossier ou URI HDFS)")
    p.add_argument("--model-path", default="/app/models/random_forest")
    p.add_argument("--artifacts", default="/app/data/artifacts")
    p.add_argument("--manifest", default="", help="manifeste modèle (défaut: <artifacts>/model_manifest.json)")
    p.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD)
    p.add_argument("--min-count", type=int, default=5)
    p.add_argument("--limit", type=int, default=500)
    p.add_argument("--output-csv", default="", help="CSV optionnel des prédictions (chemin local ou HDFS)")
    p.add_argument("--log-level", default="WARN")
    return p.parse_args(argv)


def _format_ts(value: Any) -> str:
    if value is None:
        return ""
    if hasattr(value, "strftime"):
        try:
            return value.strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            pass
    return str(value)


def _write_local_csv(records: list[dict[str, Any]], path: str) -> None:
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    fields = ["key", "machine_id", "window_start", "window_end", "probability", "prediction", "risk_level", "count", "actual_label", "source"]
    with out.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in records:
            writer.writerow(row)


def run_spark_scoring(args: argparse.Namespace) -> int:
    """Spark driver; imports PySpark and ml/features only when invoked."""
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    try:
        from pyspark.ml import PipelineModel
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F
        from pyspark.sql.types import DoubleType
    except Exception as exc:  # noqa: BLE001
        print(f"[score-batch] PySpark indisponible ({exc}) — scoring Spark désactivé", file=sys.stderr)
        return 2

    try:
        from features import build_feature_dataset, read_clean_csv  # noqa: E402
    except Exception as exc:  # noqa: BLE001
        print(f"[score-batch] features.py indisponible ({exc})", file=sys.stderr)
        return 2

    artifacts = Path(args.artifacts)
    artifacts.mkdir(parents=True, exist_ok=True)
    manifest_path = Path(args.manifest) if args.manifest else artifacts / "model_manifest.json"
    if manifest_path.exists():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            print(f"[score-batch] manifeste illisible ({exc})", file=sys.stderr)
            return 2
        issues = validate_feature_contract(manifest)
        if issues:
            print("[score-batch] contrat modèle incompatible: " + "; ".join(issues), file=sys.stderr)
            return 2
    else:
        print(f"[score-batch] manifeste absent ({manifest_path}) — vérification limitée", flush=True)

    if not Path(args.model_path).exists():
        print(f"[score-batch] modèle introuvable: {args.model_path}", file=sys.stderr)
        return 2

    t0 = time.time()
    spark = (
        SparkSession.builder.appName("MaintenanceBatchScoring")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel(args.log_level)
        clean_df = read_clean_csv(spark, args.input)
        clean_rows = clean_df.count()
        feature_df = build_feature_dataset(clean_df, min_count=args.min_count)
        windows = feature_df.count()
        print(f"[score-batch] {clean_rows:,} mesures · {windows:,} fenêtres 30 min", flush=True)
        model = PipelineModel.load(args.model_path)
        prob_udf = F.udf(probability_from_vector, DoubleType())
        scored = model.transform(feature_df).select(
            F.col("machine_id"),
            F.col("window_start"),
            F.col("window_end"),
            F.col("count"),
            F.col("label"),
            prob_udf(F.col("probability")).alias("probability"),
        )
        limit = max(0, int(args.limit))
        rows = (
            scored.orderBy(F.col("probability").desc(), F.col("window_end").desc())
            .limit(limit)
            .collect()
            if limit
            else []
        )
        records = []
        for r in rows:
            records.append(
                make_prediction_record(
                    r["machine_id"],
                    _format_ts(r["window_start"]),
                    _format_ts(r["window_end"]),
                    r["probability"],
                    count=r["count"],
                    actual_label=r["label"] if r["label"] is not None else None,
                    threshold=args.threshold,
                    source="spark-mllib-batch",
                )
            )
        summary, pred_path, summary_path = write_batch_artifacts(
            records,
            artifacts,
            threshold=args.threshold,
            extra={
                "run": {
                    "input": args.input,
                    "model_path": args.model_path,
                    "manifest_checked": bool(manifest_path.exists()),
                    "source_rows_clean": int(clean_rows),
                    "feature_windows": int(windows),
                    "returned_predictions": len(records),
                    "limit": limit,
                    "min_count": int(args.min_count),
                    "elapsed_seconds": round(time.time() - t0, 2),
                }
            },
        )
        if args.output_csv:
            if "://" not in args.output_csv:
                _write_local_csv(records, args.output_csv)
            else:
                scored_out = scored.select(
                    "machine_id", "window_start", "window_end", "count", "probability"
                )
                scored_out.write.mode("overwrite").option("header", "true").csv(args.output_csv)
        print(
            f"[score-batch] {len(records)} prédictions · risque élevé={summary['high_risk']} "
            f"· {summary_path.name} / {pred_path.name}",
            flush=True,
        )
        return 0
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    return run_spark_scoring(args)


if __name__ == "__main__":
    raise SystemExit(main())
