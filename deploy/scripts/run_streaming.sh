#!/usr/bin/env bash
# Lance le job Spark Structured Streaming (alertes 5 min + état + prédictions 30 min).
# Prérequis : docker compose up -d hbase namenode datanode (et backend/frontend pour l'UI)
#              puis bash deploy/scripts/setup_hbase.sh
set -euo pipefail

RUN_SECONDS="${RUN_SECONDS:-90}"
INPUT_PATH="${STREAM_INPUT:-/app/data/stream}"
OUTPUT_DIR="${STREAM_OUTPUT:-/app/data/artifacts}"
CHECKPOINT_BASE="${CHECKPOINT_BASE:-/app/data/checkpoints}"
MODEL_PATH="${MODEL_PATH:-/app/models/random_forest}"
MODEL_MANIFEST="${MODEL_MANIFEST:-$OUTPUT_DIR/model_manifest.json}"
PREDICTION_THRESHOLD="${PREDICTION_THRESHOLD:-}"
USE_HBASE="${USE_HBASE:-1}"
RESET="${RESET_CHECKPOINTS:-1}"
WATERMARK="${WATERMARK:-10 minutes}"
ALERT_WINDOW="${ALERT_WINDOW:-5 minutes}"
ALERT_SLIDE="${ALERT_SLIDE:-1 minute}"
FEATURE_WINDOW="${FEATURE_WINDOW:-30 minutes}"
FEATURE_SLIDE="${FEATURE_SLIDE:-1 minute}"
MIN_PREDICTION_COUNT="${MIN_PREDICTION_COUNT:-5}"
TEMP_THRESHOLD="${TEMP_THRESHOLD:-85.0}"
VIB_THRESHOLD="${VIB_THRESHOLD:-7.0}"
PRESSURE_THRESHOLD="${PRESSURE_THRESHOLD:-3.2}"
SPARK_LOG_LEVEL="${SPARK_LOG_LEVEL:-WARN}"
HOST_UID="${HOST_UID:-$(id -u)}"
HOST_GID="${HOST_GID:-$(id -g)}"

# Le push HDFS (stream_to_hdfs.sh) archive data/stream vers data/runtime/stream_sent.
# Si le job est relancé seul après ce push, on restaure les derniers fichiers
# archivés pour que le streaming produise bien alertes et prédictions.
if [ "${STREAM_AUTOSEED:-1}" = "1" ]; then
  shopt -s nullglob
  existing=(data/stream/*.csv)
  archived=(data/runtime/stream_sent/*.csv)
  if [ "${#existing[@]}" -eq 0 ] && [ "${#archived[@]}" -gt 0 ]; then
    mkdir -p data/stream
    seed_count="${STREAM_SEED_FILES:-60}"
    ls -1t data/runtime/stream_sent/*.csv | head -n "$seed_count" | while IFS= read -r f; do
      cp -p "$f" data/stream/
    done
    echo "[streaming] data/stream vide — ${seed_count} fichiers max restaurés depuis stream_sent"
  fi
fi

docker compose --profile jobs run --rm -T \
  -e RUN_SECONDS="$RUN_SECONDS" \
  -e INPUT_PATH="$INPUT_PATH" \
  -e OUTPUT_DIR="$OUTPUT_DIR" \
  -e CHECKPOINT_BASE="$CHECKPOINT_BASE" \
  -e MODEL_PATH="$MODEL_PATH" \
  -e MODEL_MANIFEST="$MODEL_MANIFEST" \
  -e PREDICTION_THRESHOLD="$PREDICTION_THRESHOLD" \
  -e USE_HBASE="$USE_HBASE" \
  -e RESET_CHECKPOINTS="$RESET" \
  -e WATERMARK="$WATERMARK" \
  -e ALERT_WINDOW="$ALERT_WINDOW" \
  -e ALERT_SLIDE="$ALERT_SLIDE" \
  -e FEATURE_WINDOW="$FEATURE_WINDOW" \
  -e FEATURE_SLIDE="$FEATURE_SLIDE" \
  -e MIN_PREDICTION_COUNT="$MIN_PREDICTION_COUNT" \
  -e TEMP_THRESHOLD="$TEMP_THRESHOLD" \
  -e VIB_THRESHOLD="$VIB_THRESHOLD" \
  -e PRESSURE_THRESHOLD="$PRESSURE_THRESHOLD" \
  -e SPARK_LOG_LEVEL="$SPARK_LOG_LEVEL" \
  -e PYTHONUNBUFFERED=1 \
  -e HOST_UID="$HOST_UID" \
  -e HOST_GID="$HOST_GID" \
  -e HBASE_HOST="${HBASE_HOST:-hbase}" \
  -e HBASE_PORT="${HBASE_PORT:-9090}" \
  -e SPARK_LOCAL_DIRS=/tmp/spark-local \
  -e HOME=/tmp \
  -e TRIGGER_SECONDS="${TRIGGER_SECONDS:-1.0}" \
  -e MAX_FILES_PER_TRIGGER="${MAX_FILES_PER_TRIGGER:-5}" \
  spark-jobs bash -lc '
    set -uo pipefail
    # Les workers Python de Spark doivent importer inference/ml/hbase_writer.
    export PYTHONPATH="${PYTHONPATH:-}:/app:/app/streaming:/app/ml"
    if [ "${RESET_CHECKPOINTS:-0}" = "1" ]; then
      rm -rf "${CHECKPOINT_BASE}/state" "${CHECKPOINT_BASE}/alerts" "${CHECKPOINT_BASE}/predictions"
    fi
    mkdir -p "${OUTPUT_DIR}" "${CHECKPOINT_BASE}"
    status=0
    spark_args=(
      --input-path "$INPUT_PATH"
      --output-dir "$OUTPUT_DIR"
      --checkpoint-base "$CHECKPOINT_BASE"
      --model-path "$MODEL_PATH"
      --manifest "$MODEL_MANIFEST"
      --watermark "$WATERMARK"
      --alert-window "$ALERT_WINDOW"
      --alert-slide "$ALERT_SLIDE"
      --feature-window "$FEATURE_WINDOW"
      --feature-slide "$FEATURE_SLIDE"
      --min-prediction-count "$MIN_PREDICTION_COUNT"
      --temp-threshold "$TEMP_THRESHOLD"
      --vib-threshold "$VIB_THRESHOLD"
      --pressure-threshold "$PRESSURE_THRESHOLD"
      --hbase-host "$HBASE_HOST"
      --hbase-port "$HBASE_PORT"
      --use-hbase "$USE_HBASE"
      --max-files-per-trigger "$MAX_FILES_PER_TRIGGER"
      --trigger-seconds "$TRIGGER_SECONDS"
      --run-seconds "$RUN_SECONDS"
    )
    if [ -n "${PREDICTION_THRESHOLD:-}" ]; then
      spark_args+=(--prediction-threshold "$PREDICTION_THRESHOLD")
    fi
    spark-submit --master "local[2]" --conf spark.ui.enabled=false --conf spark.jars.ivy=/tmp/.ivy2 \
      /app/streaming/spark_streaming.py "${spark_args[@]}" || status=$?
    # Rendre les fichiers produits au propriétaire de l hote (lisibles/committables)
    chown -R "${HOST_UID}:${HOST_GID}" "$OUTPUT_DIR" "$CHECKPOINT_BASE" 2>/dev/null || true
    exit "$status"
  '
