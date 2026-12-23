#!/usr/bin/env python3
"""Spark Structured Streaming — alertes, état HBase et prédictions.

Pipeline :
  1. Lecture des fichiers CSV du flux (fichiers complets uniquement)
  2. Watermark 10 minutes + déduplication (machine_id, event_time)
  3. Fenêtres glissantes de 5 min (pas 1 min), mode update → alertes
  4. Fenêtres 30 min (pas 1 min) → variables du modèle → Random Forest
     (manifeste + contrat de features vérifiés via streaming/inference.py)
  5. Écriture HBase (happybase/Thrift) + fichiers JSON de secours pour l'API
"""
from __future__ import annotations

import argparse
import os
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hbase_writer import (  # noqa: E402
    build_alert_record,
    hbase_row_key,
    iso_from_value,
    update_live_state,
    upsert_alerts,
    upsert_predictions,
    write_hbase_rows,
)
from inference import (  # noqa: E402
    FEATURE_COLS,
    hbase_rows_from_records,
    load_manifest,
    manifest_default_threshold,
    score_batch,
    validate_manifest,
)

try:  # pragma: no cover - exercised in the Spark image
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType

    _HAS_PYSPARK = True
except Exception:  # noqa: BLE001 - allow importing helpers without PySpark
    PipelineModel = None  # type: ignore[assignment]
    SparkSession = None  # type: ignore[assignment]
    F = None  # type: ignore[assignment]
    IntegerType = StringType = StructField = StructType = None  # type: ignore[assignment]
    _HAS_PYSPARK = False


def _require_spark() -> None:
    if not _HAS_PYSPARK:
        raise RuntimeError("PySpark est requis pour le job Structured Streaming")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Spark Structured Streaming maintenance prédictive")
    p.add_argument("--input-path", default="data/stream")
    p.add_argument("--output-dir", default="data/artifacts")
    p.add_argument("--checkpoint-base", default="data/checkpoints")
    p.add_argument("--model-path", default="models/random_forest")
    p.add_argument("--manifest", default="", help="model_manifest.json (défaut: <output-dir>/model_manifest.json)")
    p.add_argument("--watermark", default="10 minutes")
    p.add_argument("--alert-window", default="5 minutes")
    p.add_argument("--alert-slide", default="1 minute")
    p.add_argument("--feature-window", default="30 minutes")
    p.add_argument("--feature-slide", default="1 minute")
    p.add_argument("--temp-threshold", type=float, default=85.0)
    p.add_argument("--vib-threshold", type=float, default=7.0)
    p.add_argument("--pressure-threshold", type=float, default=3.2)
    p.add_argument("--trigger-seconds", type=float, default=1.0)
    p.add_argument("--max-files-per-trigger", type=int, default=5)
    p.add_argument("--run-seconds", type=float, default=0, help="0 = tourne jusqu'à arrêt manuel")
    p.add_argument("--hbase-host", default=os.environ.get("HBASE_HOST", "hbase"))
    p.add_argument("--hbase-port", type=int, default=int(os.environ.get("HBASE_PORT", "9090")))
    p.add_argument("--state-table", default="machine_state")
    p.add_argument("--alerts-table", default="alerts")
    p.add_argument("--predictions-table", default="predictions")
    p.add_argument("--use-hbase", type=int, default=1)
    p.add_argument("--min-prediction-count", type=int, default=5)
    p.add_argument("--prediction-threshold", type=float, default=None,
                   help="seuil de classe (défaut: deployment.default_threshold du manifeste)")
    return p.parse_args()


def build_spark(app_name: str = "MaintenancePredictiveStreaming") -> SparkSession:
    _require_spark()
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.streaming.backpressure.enabled", "true")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )


def read_clean_stream(spark: SparkSession, args: argparse.Namespace):
    _require_spark()
    schema = StructType(
        [
            StructField("machine_id", StringType()),
            StructField("event_time", StringType()),
            StructField("temperature", StringType()),
            StructField("vibration", StringType()),
            StructField("pression", StringType()),
            StructField("panne", StringType()),
        ]
    )
    raw = (
        spark.readStream.format("csv")
        .option("header", "true")
        .option("mode", "DROPMALFORMED")
        .option("pathGlobFilter", "*.csv")
        .option("maxFilesPerTrigger", args.max_files_per_trigger)
        .schema(schema)
        .load(args.input_path)
    )
    parsed = (
        raw.select(
            F.col("machine_id"),
            F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss").alias("event_ts"),
            F.col("temperature").cast("double").alias("temperature"),
            F.col("vibration").cast("double").alias("vibration"),
            F.col("pression").cast("double").alias("pression"),
            F.col("panne").cast("int").alias("panne"),
        )
        .filter(
            F.col("machine_id").isNotNull()
            & F.col("machine_id").rlike("^M[0-9]+$")
            & F.col("event_ts").isNotNull()
            & F.col("temperature").between(-20.0, 200.0)
            & F.col("vibration").between(0.0, 100.0)
            & F.col("pression").between(0.0, 20.0)
            & F.col("panne").isin(0, 1)
        )
        .withWatermark("event_ts", args.watermark)
        .dropDuplicates(["machine_id", "event_ts"])
    )
    return parsed


def make_state_writer(args: argparse.Namespace):
    def write_state_batch(batch_df, batch_id: int):
        if batch_df.isEmpty():
            return
        rows = batch_df.orderBy(F.col("event_ts").desc()).collect()
        seen = set()
        states = []
        hbase_rows = []
        now_iso = time.strftime("%Y-%m-%d %H:%M:%S")
        for r in rows:
            mid = r["machine_id"]
            if mid in seen:
                continue
            seen.add(mid)
            ts_str = iso_from_value(r["event_ts"])
            state = {
                "machine_id": mid,
                "event_time": ts_str,
                "temperature": float(r["temperature"]),
                "vibration": float(r["vibration"]),
                "pression": float(r["pression"]),
                "panne": int(r["panne"]),
            }
            states.append(state)
            epoch_ms = int(r["event_ts"].timestamp() * 1000)
            key = hbase_row_key(mid, epoch_ms)
            hbase_rows.append(
                (
                    key,
                    {
                        "machine_id": mid,
                        "event_time": ts_str,
                        "temperature": state["temperature"],
                        "vibration": state["vibration"],
                        "pression": state["pression"],
                        "panne": state["panne"],
                        "updated_at": now_iso,
                    },
                )
            )
        update_live_state(args.output_dir, states)
        if args.use_hbase:
            write_hbase_rows(args.hbase_host, args.hbase_port, args.state_table, hbase_rows)

    return write_state_batch


def make_alert_writer(args: argparse.Namespace):
    def write_alert_batch(batch_df, batch_id: int):
        if batch_df.isEmpty():
            return
        rows = [r.asDict(recursive=True) for r in batch_df.collect()]
        records = []
        hbase_rows = []
        for row in rows:
            record = build_alert_record(row)
            records.append(record)
            hbase_rows.append(
                (
                    record["key"],
                    {
                        "machine_id": record["machine_id"],
                        "window_start": record["window_start"],
                        "window_end": record["window_end"],
                        "severity": record["severity"],
                        "alert_type": record["alert_type"],
                        "message": record["message"],
                        "avg_temperature": record["avg_temperature"],
                        "max_temperature": record["max_temperature"],
                        "avg_vibration": record["avg_vibration"],
                        "max_vibration": record["max_vibration"],
                        "avg_pression": record["avg_pression"],
                        "min_pression": record["min_pression"],
                        "max_panne": record["max_panne"],
                        "count": record["count"],
                    },
                )
            )
        upsert_alerts(args.output_dir, records)
        if args.use_hbase:
            write_hbase_rows(args.hbase_host, args.hbase_port, args.alerts_table, hbase_rows)
        print(f"[streaming][alerts] batch={batch_id} nouvelles alertes={len(records)}", flush=True)

    return write_alert_batch


def make_prediction_writer(
    args: argparse.Namespace,
    model: PipelineModel,
    threshold: float | None = None,
):
    if threshold is None:
        threshold = args.prediction_threshold
    if threshold is None:
        threshold = 0.5
    threshold = float(threshold)

    def write_prediction_batch(batch_df, batch_id: int):
        if batch_df.isEmpty():
            return
        records = score_batch(
            model,
            batch_df,
            threshold=threshold,
            source="spark-mllib-streaming",
        )
        if not records:
            return
        upsert_predictions(args.output_dir, records)
        if args.use_hbase:
            write_hbase_rows(
                args.hbase_host,
                args.hbase_port,
                args.predictions_table,
                hbase_rows_from_records(records),
            )
        print(f"[streaming][predictions] batch={batch_id} lignes={len(records)}", flush=True)

    return write_prediction_batch


def main() -> int:
    args = parse_args()
    Path(args.output_dir).mkdir(parents=True, exist_ok=True)
    # clean checkpoint dirs for reproducible demo runs if requested via env
    if os.environ.get("RESET_CHECKPOINTS", "0") == "1":
        for name in ("state", "alerts", "predictions"):
            shutil.rmtree(Path(args.checkpoint_base) / name, ignore_errors=True)

    manifest_path = Path(args.manifest) if args.manifest else Path(args.output_dir) / "model_manifest.json"
    manifest = load_manifest(manifest_path)
    manifest_validation = validate_manifest(manifest)
    threshold = (
        float(args.prediction_threshold)
        if args.prediction_threshold is not None
        else manifest_default_threshold(manifest)
    )
    if not manifest_validation["valid"]:
        print(
            f"[streaming] manifeste absent/invalide ({manifest_path}): "
            f"{'; '.join(manifest_validation['issues'][:4])}",
            flush=True,
        )

    spark = build_spark()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    print(f"[streaming] input={args.input_path} output={args.output_dir} hbase={args.hbase_host}:{args.hbase_port}", flush=True)

    stream = read_clean_stream(spark, args)
    queries = []
    trigger = f"{max(args.trigger_seconds, 0.5):.1f} seconds"

    # 1) Latest state per machine
    q_state = (
        stream.writeStream.outputMode("append")
        .foreachBatch(make_state_writer(args))
        .option("checkpointLocation", str(Path(args.checkpoint_base) / "state"))
        .trigger(processingTime=trigger)
        .queryName("machine_state")
        .start()
    )
    queries.append(q_state)

    # 2) 5-minute sliding alert windows (mode update)
    windowed = (
        stream.groupBy("machine_id", F.window(F.col("event_ts"), args.alert_window, args.alert_slide))
        .agg(
            F.avg("temperature").alias("avg_temperature"),
            F.max("temperature").alias("max_temperature"),
            F.avg("vibration").alias("avg_vibration"),
            F.max("vibration").alias("max_vibration"),
            F.avg("pression").alias("avg_pression"),
            F.min("pression").alias("min_pression"),
            F.max("panne").alias("max_panne"),
            F.count("*").alias("count"),
        )
    )
    alert_condition = (
        (F.col("avg_temperature") > args.temp_threshold)
        | (F.col("max_vibration") > args.vib_threshold)
        | (F.col("avg_vibration") > args.vib_threshold)
        | (F.col("avg_pression") < args.pressure_threshold)
    )
    alerts_df = (
        windowed.filter(alert_condition)
        .select(
            "machine_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "avg_temperature",
            "max_temperature",
            "avg_vibration",
            "max_vibration",
            "avg_pression",
            "min_pression",
            "max_panne",
            "count",
        )
    )
    q_alerts = (
        alerts_df.writeStream.outputMode("update")
        .foreachBatch(make_alert_writer(args))
        .option("checkpointLocation", str(Path(args.checkpoint_base) / "alerts"))
        .trigger(processingTime=trigger)
        .queryName("alerts_5m")
        .start()
    )
    queries.append(q_alerts)

    # 3) Model inference over 30-minute feature windows
    model_path = Path(args.model_path)
    if model_path.exists():
        if not manifest_validation["valid"]:
            print(
                "[streaming] modèle présent mais manifeste invalide/absent — prédictions désactivées",
                flush=True,
            )
        else:
            try:
                model = PipelineModel.load(str(model_path))
                feature_df = (
                    stream.groupBy(
                        "machine_id",
                        F.window(F.col("event_ts"), args.feature_window, args.feature_slide),
                    )
                    .agg(
                        F.avg("temperature").alias("temperature_mean_30m"),
                        F.stddev_pop("temperature").alias("temperature_std_30m"),
                        F.max("temperature").alias("temperature_max_30m"),
                        (F.max("temperature") - F.min("temperature")).alias("temperature_range_30m"),
                        F.avg("vibration").alias("vibration_mean_30m"),
                        F.stddev_pop("vibration").alias("vibration_std_30m"),
                        F.max("vibration").alias("vibration_max_30m"),
                        (F.max("vibration") - F.min("vibration")).alias("vibration_range_30m"),
                        F.avg("pression").alias("pression_mean_30m"),
                        F.stddev_pop("pression").alias("pression_std_30m"),
                        F.max("pression").alias("pression_max_30m"),
                        (F.max("pression") - F.min("pression")).alias("pression_range_30m"),
                        F.count("*").alias("count"),
                    )
                    .filter(F.col("count") >= args.min_prediction_count)
                    .select(
                        "machine_id",
                        F.col("window.start").alias("window_start"),
                        F.col("window.end").alias("window_end"),
                        "count",
                        *FEATURE_COLS,
                    )
                )
                q_pred = (
                    feature_df.writeStream.outputMode("update")
                    .foreachBatch(make_prediction_writer(args, model, threshold))
                    .option("checkpointLocation", str(Path(args.checkpoint_base) / "predictions"))
                    .trigger(processingTime=trigger)
                    .queryName("predictions_30m")
                    .start()
                )
                queries.append(q_pred)
                print(
                    f"[streaming] requête prédictions 30 min démarrée (seuil={threshold}, "
                    f"manifeste validé {manifest_validation['checks_passed']}/{manifest_validation['checks_total']})",
                    flush=True,
                )
            except Exception as exc:
                print(f"[streaming] modèle indisponible ({exc}) — prédictions désactivées", flush=True)
    else:
        print(f"[streaming] modèle introuvable à {model_path} — prédictions désactivées", flush=True)

    try:
        if args.run_seconds and args.run_seconds > 0:
            end = time.time() + args.run_seconds
            while time.time() < end and any(q.isActive for q in queries):
                time.sleep(2)
            print("[streaming] durée d'exécution atteinte, arrêt des requêtes…", flush=True)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("[streaming] interruption demandée", flush=True)
    finally:
        for q in queries:
            try:
                q.stop()
            except Exception:
                pass
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
