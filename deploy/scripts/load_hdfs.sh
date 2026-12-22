#!/usr/bin/env bash
# Charge les CSV bruts dans HDFS (/projet/raw) et crée l'arborescence du projet.
set -euo pipefail

RAW_DIR="${1:-data/raw}"
NAMENODE_CONTAINER="${NAMENODE_CONTAINER:-mp-namenode}"

if ! docker ps --format '{{.Names}}' | grep -q "^${NAMENODE_CONTAINER}$"; then
  echo "Le conteneur ${NAMENODE_CONTAINER} n'est pas démarré. Lancez: docker compose up -d" >&2
  exit 1
fi

if [ ! -d "$RAW_DIR" ] || [ -z "$(ls -A "$RAW_DIR" 2>/dev/null)" ]; then
  echo "Aucun fichier dans $RAW_DIR. Lancez d'abord: make sample ou make full" >&2
  exit 1
fi

docker exec "$NAMENODE_CONTAINER" bash -lc \
  'hdfs dfs -mkdir -p /projet/raw /projet/clean /projet/stats /projet/warehouse /projet/model /projet/stream /projet/checkpoint && hdfs dfs -chmod -R 777 /projet'

docker exec "$NAMENODE_CONTAINER" bash -lc 'rm -rf /tmp/mp_upload && mkdir -p /tmp/mp_upload'
docker cp "${RAW_DIR}/." "${NAMENODE_CONTAINER}:/tmp/mp_upload/"
docker exec "$NAMENODE_CONTAINER" bash -lc \
  'hdfs dfs -rm -r -f /projet/raw/* >/dev/null 2>&1 || true; hdfs dfs -put -f /tmp/mp_upload/* /projet/raw/ && rm -rf /tmp/mp_upload && hdfs dfs -ls -h /projet/raw'
