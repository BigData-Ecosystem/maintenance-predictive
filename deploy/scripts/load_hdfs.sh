#!/usr/bin/env bash
# Charge les CSV bruts dans HDFS (/projet/raw) via tools/ingest.py :
# manifeste SHA-256, staging temporaire, commit atomique et vérification distante.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

RAW_DIR="${1:-data/raw}"
NAMENODE_CONTAINER="${NAMENODE_CONTAINER:-mp-namenode}"
MANIFEST="${INGEST_MANIFEST:-data/artifacts/ingest_manifest.json}"

if ! docker ps --format '{{.Names}}' | grep -q "^${NAMENODE_CONTAINER}$"; then
  echo "Le conteneur ${NAMENODE_CONTAINER} n'est pas démarré. Lancez: docker compose up -d" >&2
  exit 1
fi

if [ ! -d "$RAW_DIR" ] || [ -z "$(ls -A "$RAW_DIR" 2>/dev/null)" ]; then
  echo "Aucun fichier dans $RAW_DIR. Lancez d'abord: make sample ou make full" >&2
  exit 1
fi

PYTHONDONTWRITEBYTECODE=1 python3 tools/ingest.py upload \
  --raw-dir "$RAW_DIR" \
  --hdfs-dir /projet/raw \
  --container "$NAMENODE_CONTAINER" \
  --manifest "$MANIFEST" \
  --generate-manifest \
  --replace
