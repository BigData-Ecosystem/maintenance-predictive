#!/usr/bin/env bash
# Étape 3 : nettoyage Pig /projet/raw -> /projet/clean + comptages avant/après.
set -euo pipefail

INPUT="${INPUT:-/projet/raw}"
CLEAN="${CLEAN:-/projet/clean}"
COUNTS="${COUNTS:-/projet/counts}"

docker compose --profile jobs run --rm -T pig bash -lc "
  hdfs dfs -rm -r -f '${CLEAN}' '${COUNTS}' >/dev/null 2>&1 || true
  pig -param input='${INPUT}' -param clean='${CLEAN}' -param counts='${COUNTS}' -f /app/pig/clean.pig
  echo '--- comptages Pig ---'
  for k in raw valid clean; do echo -n \"\$k: \"; hdfs dfs -cat '${COUNTS}'/\$k/part-* | head -1; done
"

CLEAN_HDFS="${CLEAN:-/projet/clean}" bash "$(dirname "$0")/export_clean.sh"
