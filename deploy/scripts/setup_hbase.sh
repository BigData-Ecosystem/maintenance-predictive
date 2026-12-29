#!/usr/bin/env bash
# Crée les tables HBase (machine_state, alerts, predictions) via Thrift.
set -euo pipefail

# Le serveur Thrift HBase peut mettre plusieurs dizaines de secondes à
# répondre après le démarrage du conteneur : on réessaie la connexion.
docker compose --profile jobs run --rm -T spark-jobs \
  python3 streaming/hbase_setup.py \
    --host "${HBASE_HOST:-hbase}" \
    --port "${HBASE_PORT:-9090}" \
    --retries "${HBASE_SETUP_RETRIES:-24}" \
    --retry-delay "${HBASE_SETUP_RETRY_DELAY:-5}" \
    --list
