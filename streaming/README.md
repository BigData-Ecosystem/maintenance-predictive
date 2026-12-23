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

## Inférence et contrat de features (Naoufal — slice V5)
`streaming/inference.py` centralise les helpers purs partagés par le job et
l'API : chargement/validation du manifeste modèle (`model_manifest.json`, seuil
`deployment.default_threshold`, contrat de 12 features), extraction de la
probabilité (vecteur Spark, liste, dict), assemblage du vecteur dans l'ordre
exact de `FEATURE_COLS`, construction des enregistrements de prédiction avec
clé HBase inversée, filtres/tri/résumé pour `/api/stream/predictions`.

Avant d'activer la requête de prédictions, `spark_streaming.py` valide le
manifeste (22 contrôles) ; si le modèle ou le manifeste est absent/invalide,
les alertes et l'état continuent mais les prédictions sont désactivées. Le score
batch hors-ligne (`ml/score_batch.py`) et le flux utilisent le même contrat de
features et de niveaux de risque (`élevé` ≥ 0,7, `moyen` ≥ 0,4, `faible` sinon).

`/api/stream/predictions` accepte `machine_id`, `risk_level`, `prediction`,
`min_probability`, `max_probability`, `window_from`, `window_to`, `sort`,
`order`, `offset` et `limit` (422 sur paramètre invalide), et renvoie `total`,
`returned`, `summary`, `filtered_summary` et la page `predictions`.

## Job Structured Streaming — intégration et sinks (Motee — primary V5)
`streaming/spark_streaming.py` expose des helpers purs importables sans
PySpark : `manifest_gate()` (validation du manifeste + seuil + activation des
prédictions), `write_manifest_validation()` → `stream_manifest_validation.json`,
`checkpoint_paths()` / `prepare_checkpoint_dirs(reset=...)` (reprise ou reset
propre des checkpoints `state`, `alerts`, `predictions`),
`state_records_from_rows()` / `alert_records_from_rows()` /
`prediction_records_from_rows()` (construction dédupliquée des enregistrements)
et `write_fallback_artifacts()` qui écrit toujours les JSON de secours puis
pousse vers HBase (retour booléen par table, injection d'une connexion pour les
tests). Une panne HBase laisse donc l'API fonctionnelle via
`alerts.json`, `live_state.json`, `stream_predictions.json` et
`alerts_summary.json`.

`deploy/scripts/run_streaming.sh` transmet les paramètres du job :
`WATERMARK`, `ALERT_WINDOW`, `ALERT_SLIDE`, `FEATURE_WINDOW`, `FEATURE_SLIDE`,
`MIN_PREDICTION_COUNT`, `TEMP_THRESHOLD`, `VIB_THRESHOLD`,
`PRESSURE_THRESHOLD`, `SPARK_LOG_LEVEL`, `PYTHONUNBUFFERED=1`,
`MODEL_MANIFEST`, `PREDICTION_THRESHOLD`, `USE_HBASE` et `RESET_CHECKPOINTS`.
Le manifeste (22 contrôles) et le seuil `deployment.default_threshold` sont
revérifiés à chaque lancement ; le job écrit aussi le rapport de porte
`stream_manifest_validation.json`.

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
La validation du flux généré s'obtient avec `STREAM_VALIDATE=1 bash deploy/scripts/stream_demo.sh`
ou `python3 generator/stream.py --validate-dir data/stream --metadata data/runtime/stream_meta.json`
(voir `generator/README.md`).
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
