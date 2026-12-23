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
HOST_UID="$(id -u)"
HOST_GID="$(id -g)"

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
    if [ "${RESET_CHECKPOINTS:-0}" = "1" ]; then
      rm -rf "${CHECKPOINT_BASE}/state" "${CHECKPOINT_BASE}/alerts" "${CHECKPOINT_BASE}/predictions"
    fi
    mkdir -p "${OUTPUT_DIR}" "${CHECKPOINT_BASE}"
    status=0
    extra=()
    if [ -n "${PREDICTION_THRESHOLD:-}" ]; then
      extra=(--prediction-threshold "$PREDICTION_THRESHOLD")
    fi
    spark-submit --master "local[2]" --conf spark.ui.enabled=false --conf spark.jars.ivy=/tmp/.ivy2 \
      /app/streaming/spark_streaming.py \
      --input-path "$INPUT_PATH" \
      --output-dir "$OUTPUT_DIR" \
      --checkpoint-base "$CHECKPOINT_BASE" \
      --model-path "$MODEL_PATH" \
      --manifest "$MODEL_MANIFEST" \
      --hbase-host "$HBASE_HOST" \
      --hbase-port "$HBASE_PORT" \
      --use-hbase "$USE_HBASE" \
      --max-files-per-trigger "$MAX_FILES_PER_TRIGGER" \
      --trigger-seconds "$TRIGGER_SECONDS" \
      --run-seconds "$RUN_SECONDS" "${extra[@]}" || status=$?
    # Rendre les fichiers produits au propriétaire de l hote (lisibles/committables)
    chown -R "${HOST_UID}:${HOST_GID}" "$OUTPUT_DIR" "$CHECKPOINT_BASE" 2>/dev/null || true
    exit "$status"
  '
