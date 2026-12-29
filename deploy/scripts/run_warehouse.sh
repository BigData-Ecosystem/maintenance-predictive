#!/usr/bin/env bash
# Construit l'entrepôt Parquet partitionné et exécute les requêtes SQL analytiques.
#
# Prérequis : image maintenance-predictive/spark-jobs (docker compose build spark-jobs,
#              ou construction depuis deploy/docker/spark/Dockerfile sur la branche motee)
#              et données nettoyées dans data/clean (make pig) ou HDFS /projet/clean.
#
# Variables :
#   WAREHOUSE_INPUT      CSV nettoyé (défaut /app/data/clean ; ou hdfs://namenode:9000/projet/clean)
#   WAREHOUSE_DIR        dossier entrepôt (défaut /app/data/warehouse)
#   WAREHOUSE_ARTIFACTS  dossier artefacts JSON (défaut /app/data/artifacts)
#   WAREHOUSE_QUERIES    fichier SQL nommé (défaut /app/warehouse/queries.sql)
set -euo pipefail

WAREHOUSE_INPUT="${WAREHOUSE_INPUT:-/app/data/clean}"
WAREHOUSE_DIR="${WAREHOUSE_DIR:-/app/data/warehouse}"
WAREHOUSE_ARTIFACTS="${WAREHOUSE_ARTIFACTS:-/app/data/artifacts}"
WAREHOUSE_QUERIES="${WAREHOUSE_QUERIES:-/app/warehouse/queries.sql}"
HOST_UID="${HOST_UID:-$(id -u)}"
HOST_GID="${HOST_GID:-$(id -g)}"
IMAGE="${SPARK_JOBS_IMAGE:-maintenance-predictive/spark-jobs:latest}"

INNER='
    set -uo pipefail
    mkdir -p "$WAREHOUSE_DIR" "$WAREHOUSE_ARTIFACTS"
    status=0
    spark-submit --master "local[2]" \
      --conf spark.ui.enabled=false \
      --conf spark.sql.session.timeZone=UTC \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      /app/warehouse/build_warehouse.py \
      --input "$WAREHOUSE_INPUT" \
      --warehouse "$WAREHOUSE_DIR" \
      --artifacts "$WAREHOUSE_ARTIFACTS" \
      --queries "$WAREHOUSE_QUERIES" || status=$?
    if [ "$status" -eq 0 ]; then
      python3 /app/warehouse/validate.py \
        --artifacts "$WAREHOUSE_ARTIFACTS" \
        --warehouse "$WAREHOUSE_DIR" \
        --ddl /app/warehouse/hive_ddl.sql \
        --output "$WAREHOUSE_ARTIFACTS/warehouse_validation.json" || status=$?
    fi
    chown -R "${HOST_UID}:${HOST_GID}" "$WAREHOUSE_DIR" "$WAREHOUSE_ARTIFACTS" 2>/dev/null || true
    exit "$status"
'

if docker compose --profile jobs config --services 2>/dev/null | grep -qx "spark-jobs"; then
  docker compose --profile jobs run --rm -T \
    -e WAREHOUSE_INPUT="$WAREHOUSE_INPUT" \
    -e WAREHOUSE_DIR="$WAREHOUSE_DIR" \
    -e WAREHOUSE_ARTIFACTS="$WAREHOUSE_ARTIFACTS" \
    -e WAREHOUSE_QUERIES="$WAREHOUSE_QUERIES" \
    -e HOST_UID="$HOST_UID" \
    -e HOST_GID="$HOST_GID" \
    -e SPARK_LOCAL_DIRS=/tmp/spark-local \
    -e HOME=/tmp \
    spark-jobs bash -lc "$INNER"
else
  if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
    echo "[warehouse] image $IMAGE introuvable." >&2
    echo "Construisez-la : docker build -f deploy/docker/spark/Dockerfile -t $IMAGE . (ou docker compose build spark-jobs)" >&2
    exit 1
  fi
  docker run --rm \
    -e WAREHOUSE_INPUT="$WAREHOUSE_INPUT" \
    -e WAREHOUSE_DIR="$WAREHOUSE_DIR" \
    -e WAREHOUSE_ARTIFACTS="$WAREHOUSE_ARTIFACTS" \
    -e WAREHOUSE_QUERIES="$WAREHOUSE_QUERIES" \
    -e HOST_UID="$HOST_UID" \
    -e HOST_GID="$HOST_GID" \
    -e SPARK_LOCAL_DIRS=/tmp/spark-local \
    -e HOME=/tmp \
    -v "$PWD":/app -w /app \
    "$IMAGE" bash -lc "$INNER"
fi
