#!/usr/bin/env bash
# Scoring batch hors-ligne avec le PipelineModel entraîné (Yassmine — slice V2).
#
# Prérequis : image maintenance-predictive/spark-jobs construite, données
# nettoyées dans data/clean (make pig) et modèle entraîné dans models/random_forest.
#
# Variables :
#   SCORE_INPUT       CSV nettoyé (défaut /app/data/clean)
#   SCORE_MODEL_PATH  PipelineModel sauvegardé (défaut /app/models/random_forest)
#   SCORE_ARTIFACTS   dossier artefacts JSON (défaut /app/data/artifacts)
#   SCORE_LIMIT       nombre max de prédictions (défaut 500)
#   SCORE_THRESHOLD   seuil de classification (défaut 0.5)
set -euo pipefail

SCORE_INPUT="${SCORE_INPUT:-/app/data/clean}"
SCORE_MODEL_PATH="${SCORE_MODEL_PATH:-/app/models/random_forest}"
SCORE_ARTIFACTS="${SCORE_ARTIFACTS:-/app/data/artifacts}"
SCORE_LIMIT="${SCORE_LIMIT:-500}"
SCORE_THRESHOLD="${SCORE_THRESHOLD:-0.5}"
SCORE_MIN_COUNT="${SCORE_MIN_COUNT:-5}"
HOST_UID="${HOST_UID:-$(id -u)}"
HOST_GID="${HOST_GID:-$(id -g)}"
IMAGE="${SPARK_JOBS_IMAGE:-maintenance-predictive/spark-jobs:latest}"

INNER='
    set -uo pipefail
    mkdir -p "$SCORE_ARTIFACTS"
    status=0
    spark-submit --master "local[2]" \
      --conf spark.ui.enabled=false \
      --conf spark.sql.session.timeZone=UTC \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      /app/ml/score_batch.py \
      --input "$SCORE_INPUT" \
      --model-path "$SCORE_MODEL_PATH" \
      --artifacts "$SCORE_ARTIFACTS" \
      --threshold "$SCORE_THRESHOLD" \
      --min-count "$SCORE_MIN_COUNT" \
      --limit "$SCORE_LIMIT" || status=$?
    chown -R "${HOST_UID}:${HOST_GID}" "$SCORE_ARTIFACTS" 2>/dev/null || true
    exit "$status"
'

if docker compose --profile jobs config --services 2>/dev/null | grep -qx "spark-jobs"; then
  docker compose --profile jobs run --rm -T \
    -e SCORE_INPUT="$SCORE_INPUT" \
    -e SCORE_MODEL_PATH="$SCORE_MODEL_PATH" \
    -e SCORE_ARTIFACTS="$SCORE_ARTIFACTS" \
    -e SCORE_LIMIT="$SCORE_LIMIT" \
    -e SCORE_THRESHOLD="$SCORE_THRESHOLD" \
    -e SCORE_MIN_COUNT="$SCORE_MIN_COUNT" \
    -e HOST_UID="$HOST_UID" \
    -e HOST_GID="$HOST_GID" \
    -e SPARK_LOCAL_DIRS=/tmp/spark-local \
    -e HOME=/tmp \
    spark-jobs bash -lc "$INNER"
else
  if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
    echo "[score-batch] image $IMAGE introuvable." >&2
    echo "Construisez-la : docker compose build spark-jobs" >&2
    exit 1
  fi
  docker run --rm \
    -e SCORE_INPUT="$SCORE_INPUT" \
    -e SCORE_MODEL_PATH="$SCORE_MODEL_PATH" \
    -e SCORE_ARTIFACTS="$SCORE_ARTIFACTS" \
    -e SCORE_LIMIT="$SCORE_LIMIT" \
    -e SCORE_THRESHOLD="$SCORE_THRESHOLD" \
    -e SCORE_MIN_COUNT="$SCORE_MIN_COUNT" \
    -e HOST_UID="$HOST_UID" \
    -e HOST_GID="$HOST_GID" \
    -e SPARK_LOCAL_DIRS=/tmp/spark-local \
    -e HOME=/tmp \
    -v "$PWD":/app -w /app \
    "$IMAGE" bash -lc "$INNER"
fi
