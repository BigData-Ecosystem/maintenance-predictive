#!/usr/bin/env bash
# Exporte le CSV nettoyé par Pig depuis HDFS (/projet/clean) vers data/clean/clean.csv
# (en-tête inclus, parties concaténées) pour les jobs Spark ML / entrepôt / streaming.
set -euo pipefail

SRC="${CLEAN_HDFS:-/projet/clean}"
PARTS_DIR="${CLEAN_PARTS_DIR:-data/runtime/hdfs_clean}"
OUT="${CLEAN_OUT:-data/clean/clean.csv}"
HOST_UID="${HOST_UID:-$(id -u)}"
HOST_GID="${HOST_GID:-$(id -g)}"

mkdir -p "$PARTS_DIR" "$(dirname "$OUT")"
rm -f "$PARTS_DIR"/part-* 2>/dev/null || true

docker compose --profile jobs run --rm -T \
  -e SRC="$SRC" -e PARTS_DIR="$PARTS_DIR" -e HOST_UID="$HOST_UID" -e HOST_GID="$HOST_GID" \
  pig bash -c '
    set -e
    rm -rf "/app/$PARTS_DIR"/*
    hdfs dfs -get -f "$SRC"/part-* "/app/$PARTS_DIR"/ 2>/dev/null || true
    chown -R "$HOST_UID:$HOST_GID" "/app/$PARTS_DIR" 2>/dev/null || true
  '

python3 - "$PARTS_DIR" "$OUT" <<'PY'
import glob
import os
import sys
from pathlib import Path

parts_dir, out_path = Path(sys.argv[1]), Path(sys.argv[2])
rows = 0
out_path.parent.mkdir(parents=True, exist_ok=True)
tmp_path = out_path.with_name(out_path.name + ".tmp")
with tmp_path.open("w", encoding="utf-8", newline="") as fh:
    fh.write("machine_id,event_time,temperature,vibration,pression,panne\n")
    for f in sorted(glob.glob(str(parts_dir / "part-*"))):
        for line in Path(f).read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if not line or line.startswith("machine_id,"):
                continue
            fh.write(line + "\n")
            rows += 1
os.replace(tmp_path, out_path)
print(f"[export-clean] {rows} lignes -> {out_path}")
PY
