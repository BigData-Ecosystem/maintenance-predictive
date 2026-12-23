#!/usr/bin/env bash
# Étape 4 : statistiques journalières par machine via Hadoop Streaming.
set -euo pipefail

INPUT="${INPUT:-/projet/clean}"
OUTPUT="${OUTPUT:-/projet/stats}"
REDUCERS="${REDUCERS:-4}"

docker compose --profile jobs run --rm -T pig bash -lc "
  hdfs dfs -rm -r -f '${OUTPUT}' >/dev/null 2>&1 || true
  STREAMING_JAR=\$(find /usr/local/hadoop/share/hadoop/tools/lib -name 'hadoop-streaming-*.jar' | head -1)
  hadoop jar \"\$STREAMING_JAR\" \
    -files /app/mapreduce/mapper.py,/app/mapreduce/reducer.py \
    -mapper 'python3 mapper.py' -reducer 'python3 reducer.py' \
    -numReduceTasks ${REDUCERS} \
    -input '${INPUT}' -output '${OUTPUT}'
  echo '--- aperçu statistiques ---'
  hdfs dfs -ls -h '${OUTPUT}'
  hdfs dfs -cat '${OUTPUT}'/part-* | head -3
"
