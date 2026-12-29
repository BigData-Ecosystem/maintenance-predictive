#!/usr/bin/env bash
# Entraîne et évalue le modèle Random Forest (Spark MLlib) sur les données nettoyées.
#
# Prérequis :
#   - image maintenance-predictive/spark-jobs construite (docker compose build spark-jobs)
#   - données nettoyées par Pig dans data/clean (make pig) OU dans HDFS /projet/clean
#
# Variables :
#   ML_INPUT        CSV nettoyé (défaut /app/data/clean ; ou hdfs://namenode:9000/projet/clean)
#   ML_ARTIFACTS    dossier des artefacts JSON (défaut /app/data/artifacts)
#   MODEL_PATH      dossier du PipelineModel sauvegardé (défaut /app/models/random_forest)
#   TRAIN_DAYS      premiers jours pour l'entraînement (défaut 5)
#   TREES, MAX_DEPTH, MAX_WEIGHT, DRIVER_MEMORY  hyperparamètres
set -euo pipefail

ML_INPUT="${ML_INPUT:-/app/data/clean}"
ML_ARTIFACTS="${ML_ARTIFACTS:-/app/data/artifacts}"
MODEL_PATH="${MODEL_PATH:-/app/models/random_forest}"
TRAIN_DAYS="${TRAIN_DAYS:-5}"
TREES="${TREES:-100}"
MAX_DEPTH="${MAX_DEPTH:-8}"
MAX_WEIGHT="${MAX_WEIGHT:-30}"
DRIVER_MEMORY="${DRIVER_MEMORY:-4g}"
HOST_UID="${HOST_UID:-$(id -u)}"
HOST_GID="${HOST_GID:-$(id -g)}"

docker compose --profile jobs run --rm -T \
  -e ML_INPUT="$ML_INPUT" \
  -e ML_ARTIFACTS="$ML_ARTIFACTS" \
  -e MODEL_PATH="$MODEL_PATH" \
  -e TRAIN_DAYS="$TRAIN_DAYS" \
  -e TREES="$TREES" \
  -e MAX_DEPTH="$MAX_DEPTH" \
  -e MAX_WEIGHT="$MAX_WEIGHT" \
  -e DRIVER_MEMORY="$DRIVER_MEMORY" \
  -e HOST_UID="$HOST_UID" \
  -e HOST_GID="$HOST_GID" \
  -e SPARK_LOCAL_DIRS=/tmp/spark-local \
  -e HOME=/tmp \
  spark-jobs bash -lc '
    set -uo pipefail
    mkdir -p "$ML_ARTIFACTS" "$(dirname "$MODEL_PATH")"
    status=0
    spark-submit --master "local[2]" --driver-memory "$DRIVER_MEMORY" \
      --conf spark.ui.enabled=false --conf spark.sql.session.timeZone=UTC \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      /app/ml/spark_ml.py \
      --input "$ML_INPUT" \
      --model-path "$MODEL_PATH" \
      --artifacts "$ML_ARTIFACTS" \
      --train-days "$TRAIN_DAYS" \
      --trees "$TREES" \
      --max-depth "$MAX_DEPTH" \
      --max-weight "$MAX_WEIGHT" || status=$?
    # Rendre les fichiers produits au propriétaire de l hôte
    chown -R "${HOST_UID}:${HOST_GID}" "$ML_ARTIFACTS" "$MODEL_PATH" 2>/dev/null || true
    exit "$status"
  '
