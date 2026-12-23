# Maintenance Prédictive — Plateforme Big Data

Projet Big Data de maintenance prédictive pour un parc de **200 machines** :
génération de données calibrées à partir du Dataset #1, ingestion HDFS, nettoyage
Pig, statistiques Hadoop Streaming MapReduce, entrepôt Hive/Parquet, modèle
Spark MLlib (panne dans les 30 prochaines minutes), temps réel Spark Structured
Streaming + HBase, API FastAPI et interface React, le tout conteneurisé avec
Docker Compose.

## 1. Architecture

```
Dataset #1 (ziya07/smart-manufacturing-iot-cloud-monitoring-dataset)
        │  profilage + calibration
        ▼
generator/generate.py ──► data/raw/raw_01..07.csv (200 machines, 10 s, 7 j, ~12,16 M lignes)
        │  deploy/scripts/load_hdfs.sh
        ▼
HDFS /projet/raw ──Pig (pig/clean.pig)──► HDFS /projet/clean + data/clean/clean.csv
        │                                      │
        │ Hadoop Streaming MapReduce          ├─► Spark MLlib : RandomForest
        │ (mapreduce/mapper.py, reducer.py)    │      ml/spark_ml.py → models/random_forest
        ▼                                      │      + data/artifacts/model_metrics.json, predictions.json
HDFS /projet/stats ──► data/artifacts/{cleaning_summary,batch_summary,daily_stats.json,csv}
                                               │
                                               ├─► Entrepôt Hive/Parquet (warehouse/)
                                               │     clean_parquet partitionné par dt
                                               │     machine_daily + 6 requêtes SQL + benchmark + plots
                                               │
generator/stream.py ──► data/stream/*.csv (atomique .csv.tmp → .csv)
        │                     │
        │                     ▼
        │             Spark Structured Streaming (streaming/spark_streaming.py)
        │               fenêtres 5 min (alertes) + 30 min (features ML)
        │               watermark 10 min, déduplication
        │                     ├──► HBase (machine_state, alerts, predictions) via Thrift
        │                     └──► JSON de secours : alerts.json, live_state.json,
        │                          stream_predictions.json, alerts_summary.json
        ▼
FastAPI backend (/api/*) ◄── data/artifacts/*.json + images PNG
        │
React + Vite + Recharts (5 pages) via nginx (/api proxy)
```

## 2. Répartition égale du travail (5 packages)

Chaque membre a réalisé un package technique complet (données/job + API +
page React + tests + artefacts) sur sa branche, puis tout a été fusionné dans
`main`. Les commits sont attribués avec l'identité Git de chaque membre.

| Membre | Branche | Package technique | Livrables principaux |
|---|---|---|---|
| **Insaf Saouiki** `insafsaouiki16@gmail.com` | `insaf` | Données & générateur + page Vue d'ensemble | `generator/*`, `deploy/scripts/load_hdfs.sh`, `stream_to_hdfs.sh`, `backend/app/routers/insaf.py` (`/api/overview`, `/api/quality`, `/api/dataset1`), `frontend/src/pages/{Overview,Quality}.jsx`, `frontend/src/sections/DashboardQuality.jsx`, `frontend/src/components/ProgressBar.jsx`, `data/sample/raw`, artefacts dataset/generator |
| **Alae Moussalaachiri** `alaemoussalaachiri7@gmail.com` | `alae` | Nettoyage Pig + MapReduce + page Machines | `pig/clean.pig`, `mapreduce/{mapper,reducer,local_pipeline,export_hdfs_batch}.py`, `deploy/scripts/{run_pig,run_mapreduce,export_batch_artifacts}.sh`, `backend/app/routers/alae.py` (`/api/machines`, `/api/machines/{id}`, `/api/batch/*`), `frontend/src/pages/{Machines,Pipeline}.jsx`, `frontend/src/sections/DashboardBatch.jsx`, `frontend/src/components/SectionHeader.jsx`, `tests/test_batch_pipeline.py` |
| **Motee Ibnmrabet** `motee.ibnmrabet1@gmail.com` | `motee` | Spark Structured Streaming + HBase + page Alertes | `streaming/{spark_streaming,hbase_writer,hbase_setup,inference,transforms}.py`, `ml/parity_check.py`, `mapreduce/export_hdfs_batch.py`, `warehouse/benchmark.py`, `generator/{stream,quality_audit}.py`, `deploy/docker/spark/Dockerfile`, `deploy/scripts/{setup_hbase,stream_demo,run_streaming,run_benchmark,export_batch_artifacts}.sh`, `docker-compose.yml` (service `spark-jobs`, HBase), `backend/app/routers/motee.py` (`/api/alerts*`, `/api/state`, `/api/stream/predictions`, `/api/realtime`), `frontend/src/pages/{Alerts,Realtime}.jsx`, `frontend/src/sections/DashboardRealtime.jsx`, `frontend/src/hooks/usePolling.js`, `frontend/src/components/LivePill.jsx`, `tests/test_streaming.py`, `tests/test_motee_slice.py`, artefacts `feature_parity.json`, `batch_export_manifest.json`, `batch_export_verification.json`, `benchmark_validation.json` |
| **Naoufal El Ouahabi** `elouahabi.naoufal1@gmail.com` (`elouahabi-naoufal`) | `naoufal` | Spark MLlib + page Prédictions + intégration | `ml/{features,spark_ml,postprocess}.py`, `ml/README.md`, `deploy/scripts/run_ml.sh`, `backend/app/routers/naoufal.py` (`/api/model*`, `/api/predictions*`), `frontend/src/pages/{Predictions,Model}.jsx`, `frontend/src/sections/DashboardModel.jsx`, `frontend/src/components/MetricBar.jsx`, `tests/test_ml.py`, artefacts ML |
| **Yassmine Hanjaf** `yassminehanjaf@gmail.com` | `yassmine` | Entrepôt Hive/Parquet + benchmarks + page Entrepôt | `warehouse/{hive_ddl.sql,queries.sql,common,build_warehouse,benchmark,plot_results}.py`, `deploy/scripts/{run_warehouse,run_benchmark}.sh`, `backend/app/routers/yassmine.py` (`/api/warehouse/*`), `frontend/src/pages/{Warehouse,Benchmark}.jsx`, `frontend/src/sections/DashboardWarehouse.jsx`, `frontend/src/hooks/useApi.js`, `frontend/src/components/ChartCard.jsx`, `tests/test_warehouse.py`, artefacts `warehouse_summary.json`, `queries_results.json`, `benchmark.json`, `plots/*.png` |

**Tableau de bord frontend** : le frontend React (Vite + Recharts) est découpé
en **5 tranches égales** (1 page primaire + 1 page secondaire + 1 section du
tableau de bord d'accueil + 1 composant/hook partagé par membre), avec une
coquille commune (`App.jsx`, `api.js`, `styles.css`). L'accueil
(`frontend/src/pages/Dashboard.jsx`) agrége les 5 domaines ; la navigation
propose 6 groupes et 11 vues. Détail : `docs/role-maps/frontend-role-map.md`.
Lancement : `cd frontend && npm run build`, puis `docker compose up -d frontend`
→ http://localhost:3000 (proxy `/api` → backend).

## 3. Données et générateur calibré

- **Source** : Dataset #1 `ziya07/smart-manufacturing-iot-cloud-monitoring-dataset`
  (profil extrait dans `generator/dataset1_profile.json` et
  `data/artifacts/dataset1_profile.json` : 100 000 lignes, 50 machines).
- **Schéma CSV** : `machine_id, event_time, temperature, vibration, pression, panne`.
- **Générateur** (`generator/generate.py`, `simulator.py`) : 200 machines,
  cadence 10 s, 7 jours → 12 096 000 lignes de base. Il ajoute 0,5 % de doublons,
  0,4 % de valeurs manquantes, des lignes mélangées et des épisodes de panne
  (200 pannes, 86 299 lignes `panne=1` sur le jeu complet).
- **Calibration** : état normal ≈ 60 °C / 2 mm/s / 5 bar ; dégradation progressive
  1 à 4 h avant la panne (+22 à +38 °C, +4,5 à +7,5 mm/s, −1,6 à −2,4 bar) ;
  panne (`panne=1`) pendant 30 min à 2 h.
- **Jeu complet** (`data/artifacts/generator_summary.json`) : 12 156 480 lignes
  (dont doublons), 60 480 doublons injectés, 151 108 cellules manquantes,
  7 fichiers `data/raw/raw_01..07.csv` (~80 Mo chacun, ~550 Mo), généré en 83,58 s.
- **Échantillon de développement** (`data/sample/raw/raw_01..02.csv`, 12 machines,
  2 jours, 60 s) : 34 732 lignes, utilisé pour les artefacts committés et les
  tests rapides.
- **Audit de qualité** (`generator/quality_audit.py`) : réconciliation générateur / CSV bruts / empreintes SHA-256 ; contrôles `summary.*`, `raw.*`, `raw.duplicate_rate` et `raw.missing_rate` écrits dans `data/artifacts/quality_audit.json` (`make quality-audit`, moteur `spark` ou `local`).
- **Flux en direct** (`generator/stream.py`) : fichiers écrits en `.csv.tmp`
  puis renommés atomiquement en `.csv`, avec doublons, valeurs manquantes et
  mesures en retard (> watermark 10 min). Scénario démo : `M001` dégrade puis
  tombe en panne. Le résumé JSON est écrit atomiquement avec compteurs
  d'injection (`duplicates_injected`, `missing_cells_injected`,
  `late_events_injected`, `failure_rows`), `files_detail` (lignes, octets,
  SHA-256 par fichier) et validation `--validate-dir` (20 contrôles, code 0/3).
- **Export batch vérifié** (`mapreduce/export_hdfs_batch.py`) : chaque export
  écrit `batch_export_manifest.json` (19 contrôles : comptages, cohérence
  logique, SHA-256, résumé recalculé) puis `batch_export_verification.json`
  (5 contrôles) ; `EXPORT_VERIFY_ONLY=1 bash deploy/scripts/export_batch_artifacts.sh`
  revérifie sans relancer HDFS.
- **Benchmark validé** (`warehouse/benchmark.py`) : helpers purs de speedups et
  cohérence des checksums, `benchmark_validation.json` (13 contrôles), mode
  `--validate-only` et code retour 3 si incohérent.
- **Parité features hors-ligne / streaming** (`ml/parity_check.py`) : recalcule
  les fenêtres 30 min en Python pur et compare les deux chemins de vecteurs
  (`ml.features` et `streaming.inference`) → `feature_parity.json` (8 contrôles,
  0 écart sur l'échantillon), exposé par `/api/model/features` (`parity`,
  `parity_available`).

## 4. Pipeline batch et résultats (échantillon 2 jours)

| Étape | Commande | Résultat |
|---|---|---|
| Génération | `make sample` / `make full` | 34 732 / 12 156 480 lignes |
| Chargement HDFS | `make load-hdfs` | `/projet/raw`, arborescence `/projet/{clean,stats,warehouse,model,stream,checkpoint}` |
| Nettoyage Pig | `make pig` | brut 34 717 → valides 34 297 → propres 34 130 (420 invalides, 167 doublons retirés, taux 98,31 %) + `data/clean/clean.csv` |
| MapReduce | `make mapreduce` | 24 machine-jours, 12 machines, 2 jours, 368 mesures en panne, pire machine M002 (117 pannes) |
| Export artefacts | `bash deploy/scripts/export_batch_artifacts.sh` | `cleaning_summary.json`, `daily_stats.json/csv`, `batch_summary.json` + `batch_export_manifest.json` (19 contrôles) + `batch_export_verification.json` (5 contrôles) |
| Entrepôt Parquet | `make warehouse` | `clean_parquet` 34 130 lignes / 2 partitions `dt` (17 081 / 17 049) + `machine_daily` 24 lignes ; CSV 1 489 Ko → Parquet 254 Ko (**×5,99**) ; 6 requêtes SQL, build 22/22 + validation 31/31 |
| Benchmark | `make bench` | CSV 603,8 ms / Parquet 314,5 ms / Parquet partitionné 339,4 ms (full scan) ; jour filtré 484,6 → 361,5 → 297,0 ms ; gains 1,92×/1,78× (full) et 1,63× (jour filtré) ; `benchmark_validation.json` 13/13 ; 5 graphiques PNG |
| MLlib Random Forest | `make ml` | 33 712 fenêtres 30 min (120 positives), split jour 1 / jour 2 (train 16 790 / test 16 922) : AUC ROC **0,999**, AUC PR **0,928**, exactitude 0,995, précision 1,000, rappel 0,133 (seuil 0,5) |
| Temps réel | `make stream-all` | 120 fichiers / 5 machines : 19 alertes (17 critiques, 2 avertissements), M001 en panne dans HBase, 5 prédictions 30 min (1 risque élevé) ; `stream_manifest_validation.json` + `stream_validation.json` (20/20) |

Détails par package : `generator/README.md`, `pig/README.md`,
`streaming/README.md`, `ml/README.md`, `warehouse/README.md`.

> **Limites honnêtes de l'échantillon** : sur 2 jours, l'entraînement ML ne
> contient qu'un seul épisode de panne (30 fenêtres positives), ce qui limite le
> rappel à 0,279 (rappel 0,39 à seuil 0,3 / précision 0,99) ; le jeu complet
> 7 jours apporte 200 pannes et davantage de positifs d'entraînement. De même,
> le benchmark sur 34 130 lignes est dominé par l'overhead Spark (~150 ms) ; les
> gains du Parquet partitionné et de la compression s'amplifient sur 12 M de lignes.

## 5. Docker & lancement

Ports par défaut (voir `.env.example`, évite les ports souvent occupés) :

| Service | Port hôte | Rôle |
|---|---|---|
| `frontend` | 3000 | Interface React servie par nginx (proxy `/api` → backend) |
| `backend` | 8100 | API FastAPI (documentation `/docs`) |
| `namenode` | 9870 (UI), 9000 (RPC) | HDFS |
| `spark-master` / `spark-worker` | 8081 / 8082 | UI Spark (jobs batch PySpark tournent dans `spark-jobs` en `local[2]`) |
| `hiveserver2` | 10000 | HiveServer2 |
| `hbase` | 16010 (UI), 9090 (Thrift), 2182 (ZK) | HBase 1.3 (entrypoint par défaut : ZK + master + regionserver + Thrift) |

Le service `spark-jobs` (profil `jobs`) utilise l'image
`maintenance-predictive/spark-jobs:latest` (`deploy/docker/spark/Dockerfile`,
base `apache/spark:3.5.0` + numpy 1.24.4 + happybase/thriftpy2) car l'image
`bde2020/spark-master` (Alpine/musl) ne permet pas d'installer numpy.

### Démarrage rapide (Docker)

```bash
cp .env.example .env 2>/dev/null || true
docker compose --profile jobs build          # backend, frontend, pig, spark-jobs
docker compose up -d --build                 # HDFS, Spark, Hive, HBase, backend, frontend

# Démonstration rapide sur l'échantillon déjà versionné (data/sample/raw)
mkdir -p data/raw && cp data/sample/raw/*.csv data/raw/   # ou make full pour 12M
make load-hdfs
make pig                                     # écrit HDFS /projet/clean + data/clean/clean.csv
make mapreduce
bash deploy/scripts/export_batch_artifacts.sh
make ml                                      # modèle -> models/random_forest, artefacts ML
make warehouse                               # Parquet partitionné + 6 requêtes SQL
make bench                                   # benchmark + graphiques PNG
make stream-all                             # tables HBase + flux 120 fichiers + job streaming
```

Puis ouvrir :

- Frontend : http://localhost:3000 (5 pages : Vue d'ensemble, Machines & stats,
  Alertes temps réel, Prédictions ML, Entrepôt & benchmarks)
- API : http://localhost:8100/docs (santé : http://localhost:8100/api/health)
- HDFS UI : http://localhost:9870 — Spark UI : http://localhost:8081 — HBase UI : http://localhost:16010

### Mode local sans cluster

```bash
python3 mapreduce/local_pipeline.py --input data/sample/raw --artifacts data/artifacts
python3 -m pytest -q
```

## 6. API FastAPI

| Groupe | Endpoints |
|---|---|
| Santé | `GET /api/health` |
| Données / qualité (Insaf) | `GET /api/overview`, `/api/quality` (artefacts bruts + rapport normalisé `report`/`valid`/`issues`), `/api/dataset1` |
| Machines / batch (Alae) | `GET /api/machines`, `/api/machines/{machine_id}`, `/api/batch/summary`, `/api/batch/daily` |
| Temps réel (Motee) | `GET /api/alerts` (filtres `machine_id`, `severity`, `search`, `limit`), `/api/alerts/summary`, `/api/state`, `/api/stream/predictions`, `/api/realtime` |
| ML (Naoufal) | `GET /api/model`, `/api/model/features` (contrat de features + déploiement), `/api/predictions` (filtres `machine_id`, `risk_level`, `actual_label`, `prediction`, `min_probability`, `max_probability`, `window_from/to`, tri, pagination), `/api/predictions/summary` |
| Entrepôt (Yassmine) | `GET /api/warehouse/summary`, `/api/warehouse/queries?name=`, `/api/warehouse/benchmark`, `/api/warehouse/plots`, `/api/warehouse/plots/{fichier}.png` |

L'API lit les artefacts dans `DATA_DIR` (`/data` en Docker, `data/` en local) et
tolère l'absence d'artefacts (réponses vides avec `available: false`).

## 7. Contrat de features ML (offline = streaming)

Pour chaque capteur `temperature`, `vibration`, `pression` et chaque fenêtre
glissante de 30 min (pas 1 min) : `{capteur}_{mean,std,max,range}_30m`
(`std` = écart-type population, `range = max − min`). Étiquette `label=1` si
une panne **démarre** dans `[window_end, window_end + 30 min)`, en excluant les
fenêtres contenant déjà `panne=1`. Split temporel 5 jours entraînement / 2 jours
test (repli jour 1 / jour 2 sur l'échantillon). Pondération des classes
`sqrt(total/classe)` estimée sur le train, plafonnée à 30.

Le job streaming applique le même PipelineModel (`VectorAssembler` +
`RandomForestClassifier`) aux fenêtres 30 min et écrit les prédictions dans
HBase (`predictions`) et `stream_predictions.json`.

Le contrat exécutable est centralisé dans `ml/features.py`
(`feature_contract()`, `feature_mapping()`, `feature_vector()`,
`label_for_window()`, `split_plan()`, `leakage_checks()`,
`class_weight_info()`, `validate_model_contract()`), sans dépendance PySpark pour
les helpers purs. `ml/spark_ml.py` valide le manifeste après entraînement
(`model_contract_validation.json`) et `streaming/inference.py` valide le même
contrat avant d'activer l'inférence en flux. `ml/parity_check.py` vérifie la
parité complète des fenêtres et des vecteurs hors-ligne / streaming
(`data/artifacts/feature_parity.json`, 8 contrôles, 16 495 fenêtres, écart max
0,0 sur 5 000 lignes) et `/api/model/features` expose `parity` et
`parity_available`. Les tests couvrent la parité vecteur hors-ligne / streaming,
le manifeste committé (22 contrôles) et les filtres/tri/pagination de
`/api/stream/predictions`.

## 8. Tests

```bash
# 98 tests : generator, batch, streaming, ML, warehouse, API, slices des 5 membres
PYTHONDONTWRITEBYTECODE=1 python3 -m pytest -q -p no:cacheprovider
cd frontend && npm run build  # build Vite de production
```

## 9. Organisation Git

- `main` : squelette initial + fusions des 5 branches (`--no-ff`), chaque
  package étant développé et commité sur sa branche avec l'identité de son auteur.
- Branches : `insaf`, `alae`, `motee`, `naoufal`, `yassmine`.
- Les données volumineuses et fichiers d'exécution (`data/raw`, `data/stream`,
  `data/clean`, `data/warehouse`, `data/checkpoints`, `models/`, `*.log`, etc.)
  sont ignorés ; seuls les artefacts JSON/CSV/PNG de démonstration sont versionnés
  dans `data/artifacts/`.
