#!/usr/bin/env bash
# Lance le benchmark CSV / Parquet / Parquet partitionné puis génère les graphiques PNG.
#
# Prérequis : image maintenance-predictive/spark-jobs et entrepôt construit
#              (bash deploy/scripts/run_warehouse.sh).
#
# Variables :
#   BENCH_INPUT          CSV nettoyé (défaut /app/data/clean)
#   BENCH_WAREHOUSE      dossier entrepôt (défaut /app/data/warehouse)
#   BENCH_ARTIFACTS      dossier artefacts (défaut /app/data/artifacts)
#   BENCH_RUNS           répétitions par requête (défaut 3)
#   BENCH_VALIDATE_ONLY  1 = valide benchmark.json existant sans relancer Spark
#   BENCH_LOG_LEVEL      niveau de log Spark (défaut WARN)
#   PLOT_ARTIFACTS / PLOT_OUTPUT_DIR  chemins hôte pour plot_results.py
set -euo pipefail

BENCH_INPUT="${BENCH_INPUT:-/app/data/clean}"
BENCH_WAREHOUSE="${BENCH_WAREHOUSE:-/app/data/warehouse}"
BENCH_ARTIFACTS="${BENCH_ARTIFACTS:-/app/data/artifacts}"
BENCH_RUNS="${BENCH_RUNS:-3}"
BENCH_VALIDATE_ONLY="${BENCH_VALIDATE_ONLY:-0}"
BENCH_LOG_LEVEL="${BENCH_LOG_LEVEL:-WARN}"
HOST_UID="${HOST_UID:-$(id -u)}"
HOST_GID="${HOST_GID:-$(id -g)}"
IMAGE="${SPARK_JOBS_IMAGE:-maintenance-predictive/spark-jobs:latest}"

INNER='
    set -uo pipefail
    mkdir -p "$BENCH_WAREHOUSE" "$BENCH_ARTIFACTS"
    status=0
    if [ "${BENCH_VALIDATE_ONLY:-0}" = "1" ]; then
      python3 /app/warehouse/benchmark.py \
        --artifacts "$BENCH_ARTIFACTS" \
        --validate-only || status=$?
    else
      spark-submit --master "local[2]" \
        --conf spark.ui.enabled=false \
        --conf spark.sql.session.timeZone=UTC \
        --conf spark.jars.ivy=/tmp/.ivy2 \
        /app/warehouse/benchmark.py \
        --input "$BENCH_INPUT" \
        --warehouse "$BENCH_WAREHOUSE" \
        --artifacts "$BENCH_ARTIFACTS" \
        --runs "$BENCH_RUNS" \
        --log-level "$BENCH_LOG_LEVEL" || status=$?
    fi
    chown -R "${HOST_UID}:${HOST_GID}" "$BENCH_WAREHOUSE" "$BENCH_ARTIFACTS" 2>/dev/null || true
    exit "$status"
'

if docker compose --profile jobs config --services 2>/dev/null | grep -qx "spark-jobs"; then
  docker compose --profile jobs run --rm -T \
    -e BENCH_INPUT="$BENCH_INPUT" \
    -e BENCH_WAREHOUSE="$BENCH_WAREHOUSE" \
    -e BENCH_ARTIFACTS="$BENCH_ARTIFACTS" \
    -e BENCH_RUNS="$BENCH_RUNS" \
    -e BENCH_VALIDATE_ONLY="$BENCH_VALIDATE_ONLY" \
    -e BENCH_LOG_LEVEL="$BENCH_LOG_LEVEL" \
    -e HOST_UID="$HOST_UID" \
    -e HOST_GID="$HOST_GID" \
    -e SPARK_LOCAL_DIRS=/tmp/spark-local \
    -e HOME=/tmp \
    spark-jobs bash -lc "$INNER"
else
  if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
    echo "[bench] image $IMAGE introuvable." >&2
    echo "Construisez-la : docker build -f deploy/docker/spark/Dockerfile -t $IMAGE . (ou docker compose build spark-jobs)" >&2
    exit 1
  fi
  docker run --rm \
    -e BENCH_INPUT="$BENCH_INPUT" \
    -e BENCH_WAREHOUSE="$BENCH_WAREHOUSE" \
    -e BENCH_ARTIFACTS="$BENCH_ARTIFACTS" \
    -e BENCH_RUNS="$BENCH_RUNS" \
    -e BENCH_VALIDATE_ONLY="$BENCH_VALIDATE_ONLY" \
    -e BENCH_LOG_LEVEL="$BENCH_LOG_LEVEL" \
    -e HOST_UID="$HOST_UID" \
    -e HOST_GID="$HOST_GID" \
    -e SPARK_LOCAL_DIRS=/tmp/spark-local \
    -e HOME=/tmp \
    -v "$PWD":/app -w /app \
    "$IMAGE" bash -lc "$INNER"
fi

if [ "${BENCH_VALIDATE_ONLY:-0}" = "1" ]; then
  exit 0
fi

# Graphiques (matplotlib côté hôte, sans Spark)
python3 "${PLOT_SCRIPT:-warehouse/plot_results.py}" \
  --artifacts "${PLOT_ARTIFACTS:-data/artifacts}" \
  --output-dir "${PLOT_OUTPUT_DIR:-data/artifacts/plots}"
