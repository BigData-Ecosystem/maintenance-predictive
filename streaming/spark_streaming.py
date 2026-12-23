#!/usr/bin/env python3
"""Spark Structured Streaming — alertes, état HBase et prédictions.

Pipeline :
  1. Lecture des fichiers CSV du flux (fichiers complets uniquement)
  2. Watermark 10 minutes + déduplication (machine_id, event_time)
  3. Fenêtres glissantes de 5 min (pas 1 min), mode update → alertes
  4. Fenêtres 30 min (pas 1 min) → variables du modèle → Random Forest
     (manifeste + contrat de features vérifiés via streaming/inference.py)
  5. Écriture HBase (happybase/Thrift) + fichiers JSON de secours pour l'API

Les helpers purs (manifest gate, checkpoints, construction des états/alertes/
prédictions, écriture JSON + HBase injectable) sont importables sans PySpark.
"""
from __future__ import annotations

import argparse
import os
import shutil
import sys
import time
from pathlib import Path
from typing import Any, Iterable, Mapping

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hbase_writer import (  # noqa: E402
    _to_ms as value_to_ms,
    atomic_write_json,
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
    build_prediction_records,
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

STREAM_MANIFEST_SCHEMA = "maintenance-predictive.stream-manifest-validation/v1"
CHECKPOINT_NAMES = ("state", "alerts", "predictions")


def _require_spark() -> None:
    if not _HAS_PYSPARK:
        raise RuntimeError("PySpark est requis pour le job Structured Streaming")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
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
    return p.parse_args(argv)


# ---------------------------------------------------------------------------
# Pure integration helpers (no PySpark required)
# ---------------------------------------------------------------------------

def _row_to_dict(row: Any) -> dict[str, Any]:
    if isinstance(row, Mapping):
        return dict(row)
    as_dict = getattr(row, "asDict", None)
    if callable(as_dict):
        try:
            value = as_dict(recursive=True)
        except TypeError:
            value = as_dict()
        if isinstance(value, Mapping):
            return dict(value)
    keys = getattr(row, "keys", None)
    if callable(keys):
        return {str(k): row[k] for k in keys()}
    return {}


def checkpoint_paths(checkpoint_base: str | Path) -> dict[str, Path]:
    base = Path(checkpoint_base)
    return {name: base / name for name in CHECKPOINT_NAMES}


def prepare_checkpoint_dirs(
    checkpoint_base: str | Path,
    reset: bool = False,
) -> dict[str, Path]:
    """Optionally remove streaming checkpoints and ensure the base exists."""
    paths = checkpoint_paths(checkpoint_base)
    if reset:
        for path in paths.values():
            shutil.rmtree(path, ignore_errors=True)
    Path(checkpoint_base).mkdir(parents=True, exist_ok=True)
    return paths


def manifest_gate(
    manifest_path: str | Path = "",
    *,
    model_path: str | Path | None = None,
    manifest: Any = None,
    threshold: float | None = None,
) -> dict[str, Any]:
    """Validate the model manifest and decide whether predictions are enabled."""
    source = manifest
    if source is None and manifest_path:
        source = load_manifest(manifest_path)
    validation = validate_manifest(source)
    resolved_threshold = (
        float(threshold)
        if threshold is not None
        else manifest_default_threshold(source)
    )
    model_present = bool(model_path) and Path(model_path).exists() if model_path else False
    enabled = bool(validation.get("valid")) and model_present
    return {
        "manifest_path": str(manifest_path) if manifest_path else "",
        "manifest": source if isinstance(source, Mapping) else None,
        "validation": validation,
        "valid": bool(validation.get("valid")),
        "threshold": float(resolved_threshold),
        "model_path": str(model_path) if model_path else "",
        "model_present": bool(model_present),
        "predictions_enabled": bool(enabled),
        "issues": list(validation.get("issues", [])),
    }


def write_manifest_validation(
    output_dir: str | Path,
    gate: Mapping[str, Any],
    filename: str = "stream_manifest_validation.json",
) -> dict[str, Any]:
    """Persist the manifest gate decision for observability/tests."""
    payload = {
        "schema": STREAM_MANIFEST_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "manifest_path": str(gate.get("manifest_path", "")),
        "model_path": str(gate.get("model_path", "")),
        "model_present": bool(gate.get("model_present")),
        "predictions_enabled": bool(gate.get("predictions_enabled")),
        "threshold": float(gate.get("threshold", 0.5)),
        "valid": bool(gate.get("valid")),
        "issues": list(gate.get("issues") or []),
        "validation": gate.get("validation") or {},
    }
    target = Path(output_dir) / filename
    atomic_write_json(target, payload)
    return payload


def state_records_from_rows(
    rows: Iterable[Any],
    *,
    now_iso: str | None = None,
) -> list[dict[str, Any]]:
    """Build latest state per machine from batch rows (newest event first)."""
    del now_iso  # state records themselves do not carry updated_at
    prepared: list[tuple[int, str, dict[str, Any], Any]] = []
    for raw in rows:
        row = _row_to_dict(raw)
        if not row:
            continue
        mid = str(row.get("machine_id", "")).strip()
        if not mid:
            continue
        ts_raw = row.get("event_ts", row.get("event_time"))
        try:
            epoch_ms = int(value_to_ms(ts_raw))
        except Exception:  # noqa: BLE001 - ignore unparseable timestamps
            continue
        prepared.append((epoch_ms, mid, row, ts_raw))
    prepared.sort(key=lambda item: -item[0])
    seen: set[str] = set()
    states: list[dict[str, Any]] = []
    for epoch_ms, mid, row, ts_raw in prepared:
        if mid in seen:
            continue
        seen.add(mid)
        states.append(
            {
                "machine_id": mid,
                "event_time": iso_from_value(ts_raw),
                "temperature": float(row.get("temperature") or 0.0),
                "vibration": float(row.get("vibration") or 0.0),
                "pression": float(row.get("pression") or 0.0),
                "panne": int(float(row.get("panne") or 0)),
            }
        )
    return states


def state_hbase_rows_from_records(
    states: Iterable[Mapping[str, Any]],
    *,
    now_iso: str | None = None,
) -> list[tuple[str, dict[str, Any]]]:
    updated = now_iso or time.strftime("%Y-%m-%d %H:%M:%S")
    rows: list[tuple[str, dict[str, Any]]] = []
    for state in states:
        mid = str(state.get("machine_id", ""))
        epoch_ms = int(value_to_ms(state.get("event_time") or 0))
        rows.append(
            (
                hbase_row_key(mid, epoch_ms),
                {
                    "machine_id": mid,
                    "event_time": iso_from_value(state.get("event_time", "")),
                    "temperature": float(state.get("temperature") or 0.0),
                    "vibration": float(state.get("vibration") or 0.0),
                    "pression": float(state.get("pression") or 0.0),
                    "panne": int(state.get("panne") or 0),
                    "updated_at": updated,
                },
            )
        )
    return rows


def alert_records_from_rows(rows: Iterable[Any]) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for raw in rows:
        row = _row_to_dict(raw)
        if not row:
            continue
        records.append(build_alert_record(row))
    return records


def alert_hbase_rows_from_records(
    records: Iterable[Mapping[str, Any]],
) -> list[tuple[str, dict[str, Any]]]:
    rows: list[tuple[str, dict[str, Any]]] = []
    for record in records:
        rows.append(
            (
                str(record.get("key", "")),
                {
                    "machine_id": record.get("machine_id"),
                    "window_start": record.get("window_start"),
                    "window_end": record.get("window_end"),
                    "severity": record.get("severity"),
                    "alert_type": record.get("alert_type"),
                    "message": record.get("message"),
                    "avg_temperature": record.get("avg_temperature"),
                    "max_temperature": record.get("max_temperature"),
                    "avg_vibration": record.get("avg_vibration"),
                    "max_vibration": record.get("max_vibration"),
                    "avg_pression": record.get("avg_pression"),
                    "min_pression": record.get("min_pression"),
                    "max_panne": record.get("max_panne"),
                    "count": record.get("count"),
                },
            )
        )
    return rows


def prediction_records_from_rows(
    rows: Iterable[Any],
    *,
    threshold: float = 0.5,
    source: str = "spark-mllib-streaming",
) -> list[dict[str, Any]]:
    return build_prediction_records(rows, threshold=threshold, source=source)


def write_fallback_artifacts(
    output_dir: str | Path,
    *,
    states: Iterable[Mapping[str, Any]] | None = None,
    alerts: Iterable[Mapping[str, Any]] | None = None,
    predictions: Iterable[Mapping[str, Any]] | None = None,
    hbase_host: str = "hbase",
    hbase_port: int = 9090,
    use_hbase: bool = True,
    tables: Mapping[str, str] | None = None,
    connection_factory: Any = None,
    now_iso: str | None = None,
    hbase_timeout_ms: int = 5000,
) -> dict[str, Any]:
    """Write JSON fallbacks first, then upsert into HBase when enabled.

    JSON artifacts are always written so the API keeps working when HBase is
    unavailable; HBase failures are reported in ``hbase_ok`` without losing
    the fallback data.
    """
    mapping = {"state": "machine_state", "alerts": "alerts", "predictions": "predictions"}
    if tables:
        mapping.update(dict(tables))
    state_list = [dict(item) for item in (states or [])]
    alert_list = [dict(item) for item in (alerts or [])]
    prediction_list = [dict(item) for item in (predictions or [])]
    result: dict[str, Any] = {
        "json": {"state": 0, "alerts": 0, "predictions": 0},
        "hbase": {"state": None, "alerts": None, "predictions": None},
        "hbase_used": bool(use_hbase),
    }
    if state_list:
        update_live_state(str(output_dir), state_list)
        result["json"]["state"] = len(state_list)
        if use_hbase:
            result["hbase"]["state"] = write_hbase_rows(
                hbase_host,
                hbase_port,
                mapping["state"],
                state_hbase_rows_from_records(state_list, now_iso=now_iso),
                timeout_ms=hbase_timeout_ms,
                connection_factory=connection_factory,
            )
    if alert_list:
        upsert_alerts(str(output_dir), alert_list)
        result["json"]["alerts"] = len(alert_list)
        if use_hbase:
            result["hbase"]["alerts"] = write_hbase_rows(
                hbase_host,
                hbase_port,
                mapping["alerts"],
                alert_hbase_rows_from_records(alert_list),
                timeout_ms=hbase_timeout_ms,
                connection_factory=connection_factory,
            )
    if prediction_list:
        upsert_predictions(str(output_dir), prediction_list)
        result["json"]["predictions"] = len(prediction_list)
        if use_hbase:
            result["hbase"]["predictions"] = write_hbase_rows(
                hbase_host,
                hbase_port,
                mapping["predictions"],
                hbase_rows_from_records(prediction_list),
                timeout_ms=hbase_timeout_ms,
                connection_factory=connection_factory,
            )
    result["hbase_ok"] = all(value in (None, True) for value in result["hbase"].values())
    result["fallback_written"] = True
    result["ok"] = True
    return result


# ---------------------------------------------------------------------------
# Spark job
# ---------------------------------------------------------------------------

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
        del batch_id
        if batch_df.isEmpty():
            return
        rows = [r.asDict(recursive=True) for r in batch_df.orderBy(F.col("event_ts").desc()).collect()]
        states = state_records_from_rows(rows)
        if not states:
            return
        write_fallback_artifacts(
            args.output_dir,
            states=states,
            use_hbase=bool(args.use_hbase),
            hbase_host=args.hbase_host,
            hbase_port=args.hbase_port,
            tables={"state": args.state_table},
        )

    return write_state_batch


def make_alert_writer(args: argparse.Namespace):
    def write_alert_batch(batch_df, batch_id: int):
        if batch_df.isEmpty():
            return
        rows = [r.asDict(recursive=True) for r in batch_df.collect()]
        records = alert_records_from_rows(rows)
        if not records:
            return
        write_fallback_artifacts(
            args.output_dir,
            alerts=records,
            use_hbase=bool(args.use_hbase),
            hbase_host=args.hbase_host,
            hbase_port=args.hbase_port,
            tables={"alerts": args.alerts_table},
        )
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
        write_fallback_artifacts(
            args.output_dir,
            predictions=records,
            use_hbase=bool(args.use_hbase),
            hbase_host=args.hbase_host,
            hbase_port=args.hbase_port,
            tables={"predictions": args.predictions_table},
        )
        print(f"[streaming][predictions] batch={batch_id} lignes={len(records)}", flush=True)

    return write_prediction_batch


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    checkpoints = prepare_checkpoint_dirs(
        args.checkpoint_base,
        reset=os.environ.get("RESET_CHECKPOINTS", "0") == "1",
    )

    manifest_path = Path(args.manifest) if args.manifest else output_dir / "model_manifest.json"
    gate = manifest_gate(
        manifest_path,
        model_path=args.model_path,
        threshold=args.prediction_threshold,
    )
    manifest_validation = gate["validation"]
    threshold = float(gate["threshold"])
    write_manifest_validation(output_dir, gate)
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
        .option("checkpointLocation", str(checkpoints["state"]))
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
        .option("checkpointLocation", str(checkpoints["alerts"]))
        .trigger(processingTime=trigger)
        .queryName("alerts_5m")
        .start()
    )
    queries.append(q_alerts)

    # 3) Model inference over 30-minute feature windows
    model_path = Path(args.model_path)
    if gate["model_present"]:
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
                    .option("checkpointLocation", str(checkpoints["predictions"]))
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
