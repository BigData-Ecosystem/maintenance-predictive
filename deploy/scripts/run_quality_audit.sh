#!/usr/bin/env bash
# Audit de qualité du jeu généré (Naoufal — slice V1) : résumé générateur + CSV bruts.
#
# Prérequis : données générées dans data/raw (make full ou make sample) et résumé
#              data/artifacts/generator_summary.json. L'image spark-jobs fournit
#              PySpark pour l'audit distribué (QUALITY_ENGINE=spark) ; le moteur
#              local (QUALITY_ENGINE=local) fonctionne avec Python 3 seul.
#
# Variables :
#   QUALITY_INPUT     répertoire CSV brut (défaut /app/data/raw)
#   QUALITY_SUMMARY   résumé générateur (défaut /app/data/artifacts/generator_summary.json)
#   QUALITY_OUTPUT    rapport JSON (défaut /app/data/artifacts/quality_audit.json)
#   QUALITY_ENGINE    spark | local | auto (défaut spark)
set -euo pipefail

QUALITY_INPUT="${QUALITY_INPUT:-/app/data/raw}"
QUALITY_SUMMARY="${QUALITY_SUMMARY:-/app/data/artifacts/generator_summary.json}"
QUALITY_OUTPUT="${QUALITY_OUTPUT:-/app/data/artifacts/quality_audit.json}"
QUALITY_ENGINE="${QUALITY_ENGINE:-spark}"
HOST_UID="${HOST_UID:-$(id -u)}"
HOST_GID="${HOST_GID:-$(id -g)}"
IMAGE="${SPARK_JOBS_IMAGE:-maintenance-predictive/spark-jobs:latest}"

INNER='
    set -uo pipefail
    mkdir -p "$(dirname "$QUALITY_OUTPUT")"
    status=0
    if [ "${QUALITY_ENGINE}" = "local" ]; then
      python3 /app/generator/quality_audit.py \
        --input "$QUALITY_INPUT" \
        --summary "$QUALITY_SUMMARY" \
        --output "$QUALITY_OUTPUT" \
        --engine local || status=$?
    else
      spark-submit --master "local[2]" \
        --conf spark.ui.enabled=false \
        --conf spark.sql.session.timeZone=UTC \
        --conf spark.jars.ivy=/tmp/.ivy2 \
        /app/generator/quality_audit.py \
        --input "$QUALITY_INPUT" \
        --summary "$QUALITY_SUMMARY" \
        --output "$QUALITY_OUTPUT" \
        --engine "${QUALITY_ENGINE}" || status=$?
    fi
    chown -R "${HOST_UID}:${HOST_GID}" "$(dirname "$QUALITY_OUTPUT")" 2>/dev/null || true
    exit "$status"
'

if docker compose --profile jobs config --services 2>/dev/null | grep -qx "spark-jobs"; then
  docker compose --profile jobs run --rm -T \
    -e QUALITY_INPUT="$QUALITY_INPUT" \
    -e QUALITY_SUMMARY="$QUALITY_SUMMARY" \
    -e QUALITY_OUTPUT="$QUALITY_OUTPUT" \
    -e QUALITY_ENGINE="$QUALITY_ENGINE" \
    -e HOST_UID="$HOST_UID" \
    -e HOST_GID="$HOST_GID" \
    -e SPARK_LOCAL_DIRS=/tmp/spark-local \
    -e HOME=/tmp \
    spark-jobs bash -lc "$INNER"
else
  if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
    echo "[quality-audit] image $IMAGE introuvable." >&2
    echo "Construisez-la : docker compose build spark-jobs (ou utilisez QUALITY_ENGINE=local avec python3)." >&2
    exit 1
  fi
  docker run --rm \
    -e QUALITY_INPUT="$QUALITY_INPUT" \
    -e QUALITY_SUMMARY="$QUALITY_SUMMARY" \
    -e QUALITY_OUTPUT="$QUALITY_OUTPUT" \
    -e QUALITY_ENGINE="$QUALITY_ENGINE" \
    -e HOST_UID="$HOST_UID" \
    -e HOST_GID="$HOST_GID" \
    -e SPARK_LOCAL_DIRS=/tmp/spark-local \
    -e HOME=/tmp \
    -v "$PWD":/app -w /app \
    "$IMAGE" bash -lc "$INNER"
fi
