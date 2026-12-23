#!/usr/bin/env bash
# Crée les tables HBase (machine_state, alerts, predictions) via Thrift.
set -euo pipefail

docker compose --profile jobs run --rm -T spark-jobs \
  python3 streaming/hbase_setup.py --host "${HBASE_HOST:-hbase}" --port "${HBASE_PORT:-9090}" --list
