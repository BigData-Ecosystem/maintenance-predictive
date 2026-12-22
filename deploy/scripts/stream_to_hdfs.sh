#!/usr/bin/env bash
# Copie les fichiers de flux complets (data/stream/*.csv) vers HDFS /projet/stream.
set -euo pipefail

STREAM_DIR="${1:-data/stream}"
NAMENODE_CONTAINER="${NAMENODE_CONTAINER:-mp-namenode}"
SENT_DIR="data/runtime/stream_sent"
mkdir -p "$SENT_DIR"

docker exec "$NAMENODE_CONTAINER" bash -lc 'hdfs dfs -mkdir -p /projet/stream && hdfs dfs -chmod -R 777 /projet'

# --loop pour surveiller en continu
LOOP=0
if [ "${2:-}" = "--watch" ]; then LOOP=1; fi

process_once() {
  for f in "$STREAM_DIR"/*.csv; do
    [ -e "$f" ] || continue
    base=$(basename "$f")
    docker exec "$NAMENODE_CONTAINER" bash -lc 'rm -rf /tmp/mp_stream_upload && mkdir -p /tmp/mp_stream_upload'
    docker cp "$f" "${NAMENODE_CONTAINER}:/tmp/mp_stream_upload/${base}"
    docker exec "$NAMENODE_CONTAINER" bash -lc "hdfs dfs -put -f /tmp/mp_stream_upload/${base} /projet/stream/${base} && rm -rf /tmp/mp_stream_upload"
    mv "$f" "$SENT_DIR/${base}"
    echo "[stream_to_hdfs] envoyé ${base}"
  done
}

if [ "$LOOP" -eq 1 ]; then
  while true; do process_once; sleep 1; done
else
  process_once
fi
