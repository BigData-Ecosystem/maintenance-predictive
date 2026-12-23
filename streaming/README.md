# Temps réel — Spark Structured Streaming + HBase

## Rôle
Lire les fichiers CSV déposés par `generator/stream.py`, calculer les alertes sur
fenêtres glissantes et appliquer le modèle MLlib sur les 30 dernières minutes,
puis écrire dans HBase et dans des fichiers JSON de secours pour l'API.

## Traitement
1. Lecture du flux CSV (fichiers complets uniquement).
2. Nettoyage/typage, filtre des plages valides.
3. `withWatermark("event_ts", "10 minutes")` + `dropDuplicates(["machine_id", "event_ts"])`.
4. Fenêtres **5 minutes glissantes chaque minute** (mode `update`) :
   - alerte si température moyenne > 85 °C
   - ou vibration max/moyenne > 7 mm/s
   - ou pression moyenne < 3,2 bar
5. Fenêtres **30 minutes glissantes chaque minute** → variables `mean/std/max/range`
   par capteur → `PipelineModel` Random Forest (mêmes features que l'entraînement).
6. Écriture HBase via happybase/Thrift :
   - `machine_state`  clé `machine_id#timestamp_inversé`
   - `alerts`         clé `machine_id#timestamp_inversé`
   - `predictions`    clé `machine_id#timestamp_inversé`
   - timestamp inversé = `9999999999999 - epoch_ms` sur 13 chiffres (plus récent en premier).

## Lancement (Docker)
```bash
# 0) Démarrer HBase + HDFS (+ backend/frontend pour l'UI)
docker compose up -d hbase namenode datanode backend frontend

# 1) Créer les tables HBase (machine_state, alerts, predictions)
bash deploy/scripts/setup_hbase.sh

# 2) Émettre le flux de démonstration (M001 dégrade 1-4 h puis tombe en panne)
bash deploy/scripts/stream_demo.sh     # ~50 s : 120 fichiers, 5 machines

# 3) Job Spark Structured Streaming (écrit HBase + JSON de secours)
RESET_CHECKPOINTS=1 RUN_SECONDS=90 bash deploy/scripts/run_streaming.sh
```
Le script construit l'image `deploy/docker/spark/Dockerfile` (PySpark 3.5 + numpy +
happybase/thriftpy2) et lance le job en mode `local[2]` avec les données montées
depuis le dépôt. `make stream-all` enchaîne ces étapes (tables HBase, flux, job). `make stream` émet seulement le flux.
Sans HBase, les fichiers `data/artifacts/alerts.json`, `live_state.json` et
`stream_predictions.json` servent de stockage de secours pour l'API/frontend.

## Format d'alerte
```json
{
  "key": "M001#9999999999999-...",
  "machine_id": "M001",
  "window_start": "2026-12-22 10:00:00",
  "window_end": "2026-12-22 10:05:00",
  "severity": "critique",
  "message": "Température moyenne 91.2 °C > 85 °C ; Vibration ...",
  "avg_temperature": 91.2,
  "avg_vibration": 8.1,
  "avg_pression": 2.7
}
```
