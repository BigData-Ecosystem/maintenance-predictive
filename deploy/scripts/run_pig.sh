#!/usr/bin/env bash
# Étape 3 : nettoyage Pig /projet/raw -> /projet/clean + comptages avant/après.
set -euo pipefail

INPUT="${INPUT:-/projet/raw}"
CLEAN="${CLEAN:-/projet/clean}"
COUNTS="${COUNTS:-/projet/counts}"

docker compose --profile jobs run --rm -T pig bash -c "
  set -e
  hdfs dfs -rm -r -f '${CLEAN}' '${COUNTS}' >/dev/null 2>&1 || true
  pig -param input='${INPUT}' -param clean='${CLEAN}' -param counts='${COUNTS}' -f /app/pig/clean.pig
  echo '--- comptages Pig ---'
  for k in raw valid clean; do
    v=\$(hdfs dfs -cat '${COUNTS}'/\$k/part-* 2>/dev/null | head -1 | cut -d, -f1 | tr -d '\r')
    echo \"\$k: \$v\"
    if [ -z \"\$v\" ]; then echo \"comptage Pig manquant: \$k\" >&2; exit 1; fi
  done
  echo '--- sortie nettoyée ---'
  hdfs dfs -ls -h '${CLEAN}' | head -20
"
