#!/usr/bin/env bash
# Pousse les fichiers de flux complets (data/stream/*.csv) vers HDFS /projet/stream.
# Logique dans tools/ingest.py push-stream (manifeste, staging, vérification SHA-256).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

STREAM_DIR="${1:-data/stream}"
NAMENODE_CONTAINER="${NAMENODE_CONTAINER:-mp-namenode}"
SENT_DIR="${STREAM_SENT_DIR:-data/runtime/stream_sent}"
LOOP=0
if [ "${2:-}" = "--watch" ] || [ "${2:-}" = "--loop" ]; then LOOP=1; fi

if ! docker ps --format '{{.Names}}' | grep -q "^${NAMENODE_CONTAINER}$"; then
  echo "Le conteneur ${NAMENODE_CONTAINER} n'est pas démarré. Lancez: docker compose up -d" >&2
  exit 1
fi

process_once() {
  PYTHONDONTWRITEBYTECODE=1 python3 tools/ingest.py push-stream \
    --stream-dir "$STREAM_DIR" \
    --hdfs-dir /projet/stream \
    --container "$NAMENODE_CONTAINER" \
    --sent-dir "$SENT_DIR"
}

if [ "$LOOP" -eq 1 ]; then
  while true; do
    process_once || true
    sleep 1
  done
else
  process_once
fi
