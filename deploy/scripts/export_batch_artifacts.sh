#!/usr/bin/env bash
# Exporte les sorties HDFS de Pig/MapReduce vers data/artifacts pour l'API et le frontend.
set -euo pipefail

EXPORT_DIR="${EXPORT_DIR:-data/runtime/hdfs_export}"
mkdir -p "$EXPORT_DIR/counts" "$EXPORT_DIR/stats"

docker compose --profile jobs run --rm -T pig bash -lc "
  mkdir -p /app/${EXPORT_DIR}/counts /app/${EXPORT_DIR}/stats
  for k in raw valid clean; do
    hdfs dfs -get -f /projet/counts/\$k/part-* /app/${EXPORT_DIR}/counts/\$k 2>/dev/null || true
  done
  hdfs dfs -get -f /projet/stats/part-* /app/${EXPORT_DIR}/stats/ 2>/dev/null || true
"
python3 mapreduce/export_hdfs_batch.py --export-dir "$EXPORT_DIR" --artifacts data/artifacts
