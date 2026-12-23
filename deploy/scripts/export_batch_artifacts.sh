#!/usr/bin/env bash
# Exporte les sorties HDFS de Pig/MapReduce vers data/artifacts pour l'API et le frontend.
# Chaque export écrit batch_export_manifest.json puis vérifie les artefacts
# (batch_export_verification.json). EXPORT_VERIFY_ONLY=1 vérifie sans relancer HDFS.
set -euo pipefail

EXPORT_DIR="${EXPORT_DIR:-data/runtime/hdfs_export}"
ARTIFACTS_DIR="${ARTIFACTS_DIR:-data/artifacts}"
EXPORT_VERIFY_ONLY="${EXPORT_VERIFY_ONLY:-0}"

if [ "$EXPORT_VERIFY_ONLY" = "1" ]; then
  PYTHONDONTWRITEBYTECODE=1 python3 mapreduce/export_hdfs_batch.py \
    --verify \
    --artifacts "$ARTIFACTS_DIR"
  exit 0
fi

mkdir -p "$EXPORT_DIR/counts" "$EXPORT_DIR/stats" "$ARTIFACTS_DIR"

docker compose --profile jobs run --rm -T pig bash -c "
  rm -rf /app/${EXPORT_DIR}
  for k in raw valid clean; do
    mkdir -p /app/${EXPORT_DIR}/counts/\$k
    hdfs dfs -get -f /projet/counts/\$k/part-* /app/${EXPORT_DIR}/counts/\$k/ 2>/dev/null || true
  done
  mkdir -p /app/${EXPORT_DIR}/stats
  hdfs dfs -get -f /projet/stats/part-* /app/${EXPORT_DIR}/stats/ 2>/dev/null || true
  find /app/${EXPORT_DIR} -type f | sort
"
PYTHONDONTWRITEBYTECODE=1 python3 mapreduce/export_hdfs_batch.py \
  --export-dir "$EXPORT_DIR" \
  --artifacts "$ARTIFACTS_DIR"
