#!/usr/bin/env bash
# Émet le flux CSV de démonstration (fichiers .csv.tmp -> .csv atomiques).
# M001 dégrade progressivement puis tombe en panne ; doublons, valeurs
# manquantes et mesures en retard (> watermark 10 min) sont injectés.
set -euo pipefail

OUT="${STREAM_OUT:-data/stream}"
MACHINES="${STREAM_MACHINES:-5}"
STEPS="${STREAM_STEPS:-120}"
BATCH="${STREAM_BATCH_SECONDS:-0.4}"
META="${STREAM_META:-data/runtime/stream_meta.json}"
VALIDATE="${STREAM_VALIDATE:-0}"

mkdir -p "$(dirname "$META")"
# Démo reproductible : repart d'un répertoire de flux propre.
rm -f "$OUT"/*.csv "$OUT"/*.tmp 2>/dev/null || true
python3 generator/stream.py \
  --output "$OUT" \
  --machines "$MACHINES" \
  --steps "$STEPS" \
  --batch-seconds "$BATCH" \
  --target-machine "${TARGET_MACHINE:-M001}" \
  --ramp-start-step "${RAMP_START_STEP:-10}" \
  --failure-step "${FAILURE_STEP:-32}" \
  --late-every "${LATE_EVERY:-15}" \
  --metadata "$META"

if [ "$VALIDATE" = "1" ]; then
  python3 generator/stream.py \
    --validate-dir "$OUT" \
    --metadata "$META" \
    --validation-output "${STREAM_VALIDATION_OUT:-data/runtime/stream_validation.json}"
fi
