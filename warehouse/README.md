# Entrepôt Hive / Parquet & benchmarks

Package E : modélisation en entrepôt (Hive), stockage **Parquet partitionné par date**,
requêtes analytiques SQL, benchmark CSV / Parquet / Parquet partitionné et
visualisations.

## 1. Chaîne de données

```
Pig /projet/clean (CSV nettoyé, en-tête)
        │
        ├─► table externe Hive  clean_csv_ext  (TEXTFILE, skip.header.line.count=1)
        │
        ▼
clean_parquet  (Parquet, PARTITIONED BY dt = yyyy-MM-dd)   ← 1 dossier par jour
        │
        ▼
machine_daily  (Parquet agrégé : 1 ligne par machine × jour)
        │
        ├─► requêtes SQL analytiques (warehouse/queries.sql)
        ├─► benchmark CSV vs Parquet vs Parquet partitionné
        └─► graphiques PNG (matplotlib)
```

Le DDL Hive est dans `warehouse/hive_ddl.sql` (base `maintenance`, tables
`clean_csv_ext`, `clean_parquet`, `machine_daily`). Le job Spark
`warehouse/build_warehouse.py` construit les mêmes tables Parquet puis exécute
`warehouse/queries.sql` sur des vues temporaires `clean_parquet` / `machine_daily`
(les requêtes sont compatibles Hive et Spark SQL).

## 2. Fichiers

| Fichier | Rôle |
|---|---|
| `warehouse/hive_ddl.sql` | DDL Hive : base, table externe CSV, Parquet partitionné `dt`, agrégat `machine_daily` |
| `warehouse/queries.sql` | 6 requêtes nommées avec métadonnées `-- @name/@title/@description` |
| `warehouse/contract.py` | contrat pur Python du résumé : normalisation des totaux/partitions/tables, validation logique, vue API |
| `warehouse/common.py` | helpers purs Python : parsing des requêtes nommées, sérialisation JSON, tailles |
| `warehouse/build_warehouse.py` | job Spark : écrit `data/warehouse/parquet/...`, `warehouse_summary.json`, `queries_results.json` et `warehouse_build_validation.json` (15 contrôles résumé/requêtes + 7 contrôles de présence/entête PAR1 des partitions, code retour 3 si invalide) |
| `warehouse/benchmark.py` | helpers purs (speedups, cohérence des checksums, assemblage/validation) + job Spark (import PySpark paresseux) → `benchmark.json` + `benchmark_validation.json` (13 contrôles, code 3 si invalide) ; `--validate-only` revérifie un benchmark existant |
| `warehouse/plot_results.py` | helpers purs de synthèse/validation du benchmark et validation du dossier de graphiques ; graphiques PNG (matplotlib importé paresseusement, sans Spark) → `data/artifacts/plots/` |
| `deploy/scripts/run_warehouse.sh` | lance `build_warehouse.py` puis `validate.py` dans l'image `spark-jobs` (compose ou `docker run`) et propage le code d'échec |
| `deploy/scripts/run_benchmark.sh` | lance `benchmark.py` (ou `--validate-only` via `BENCH_VALIDATE_ONLY=1`) puis `plot_results.py` ; env `BENCH_RUNS`, `BENCH_LOG_LEVEL` |
| `data/artifacts/warehouse_summary.json` | totaux, partitions, tables, tailles, compression, résumé requêtes |
| `data/artifacts/queries_results.json` | colonnes, lignes, SQL et temps d'exécution des 6 requêtes |
| `data/artifacts/benchmark.json` | latences médianes/min/max, tailles disque, speedups, checksums, cohérence |
| `data/artifacts/benchmark_validation.json` | rapport de validation du benchmark (13 contrôles : dataset, formats, métriques répétées, checksums, ratios) |
| `data/artifacts/plots/*.png` | 5 figures : activité quotidienne, seuils, profil horaire, latence, stockage |
| `backend/app/routers/yassmine.py` | `/api/warehouse/summary`, `/queries`, `/benchmark`, `/plots`, `/plots/{fichier}.png` |
| `frontend/src/pages/Warehouse.jsx` | tableau de bord : tables, partitions, benchmark, requêtes, graphiques |

## 3. Requêtes analytiques (`warehouse/queries.sql`)

1. `daily_overview` — mesures, machines, pannes, moyennes/max capteurs par jour.
2. `threshold_exceedance` — dépassements des seuils d'alerte (> 85 °C, > 7 mm/s, < 3,2 bar).
3. `machine_risk_ranking` — top 15 machines les plus exposées (pannes, jours en panne).
4. `hourly_failure_profile` — profil horaire des pannes et des capteurs.
5. `sensor_correlations` — corrélations de Pearson température / vibration / pression par jour.
6. `machine_daily_failures` — lecture de la table agrégée `machine_daily` (machines-jours en panne).

## 4. Résultats sur l'échantillon (34 130 mesures propres, 12 machines, 2 jours)

| Élément | Valeur |
|---|---|
| Table `clean_parquet` | 34 130 lignes · 2 partitions `dt=2026-12-22` (17 081) / `dt=2026-12-23` (17 049) |
| Table `machine_daily` | 24 lignes (12 machines × 2 jours) |
| Taille CSV → Parquet | 1 489,3 Ko → 254 Ko (**×5,99**) |
| `daily_overview` | 2 lignes · 1388 ms |
| `threshold_exceedance` | 2 lignes · 582 ms |
| `machine_risk_ranking` | 12 lignes · 893 ms |
| `hourly_failure_profile` | 24 lignes · 537 ms |
| `sensor_correlations` | 2 lignes · 660 ms |
| `machine_daily_failures` | 4 lignes · 284 ms |

Benchmark (3 mesures après warm-up, résultats identiques vérifiés par checksums :
34 130 mesures et 17 081 mesures pour `dt=2026-12-22`) :

| Format | Taille | Full scan (médiane) | Jour filtré (médiane) | Gain full scan |
|---|---|---|---|---|
| CSV brut | 1 489,3 Ko | 603,8 ms | 484,6 ms | ×1,00 |
| Parquet non partitionné | 168,0 Ko | 314,5 ms | 361,5 ms | ×1,92 |
| Parquet partitionné `dt` | 248,5 Ko | 339,4 ms | 297,0 ms | ×1,78 (×1,63 jour) |

> Sur 34 130 lignes, la latence est dominée par l'overhead Spark (~150 ms) ; le
> gain du partitionnement (pruning d'un seul dossier `dt=`) et de la
> compression devient bien plus net sur le jeu complet 7 jours (~12,16 M lignes).
> Le Parquet partitionné ajoute une légère surcharge de fichiers (248 Ko contre
> 168 Ko pour le Parquet plat) mais accélère les requêtes filtrées par date.

## 5. Exécution

Prérequis : image `maintenance-predictive/spark-jobs` (construite par
`deploy/docker/spark/Dockerfile`, branche motee ; `docker compose build spark-jobs`
une fois toutes les branches fusionnées) et données propres dans `data/clean`
(`make pig`).

```bash
# Entrepôt Parquet + 6 requêtes SQL → data/artifacts/warehouse_summary.json, queries_results.json
bash deploy/scripts/run_warehouse.sh

# Benchmark CSV / Parquet / Parquet partitionné + graphiques PNG
bash deploy/scripts/run_benchmark.sh

# Variantes
WAREHOUSE_INPUT=hdfs://namenode:9000/projet/clean bash deploy/scripts/run_warehouse.sh
BENCH_RUNS=5 BENCH_LOG_LEVEL=WARN bash deploy/scripts/run_benchmark.sh
BENCH_VALIDATE_ONLY=1 bash deploy/scripts/run_benchmark.sh
python3 warehouse/benchmark.py --validate-only --artifacts data/artifacts
python3 warehouse/plot_results.py --artifacts data/artifacts --output-dir data/artifacts/plots
```

Sur une plateforme Docker complète, le DDL Hive peut être appliqué via HiveServer2
(`beeline -u jdbc:hive2://hiveserver2:10000 -f warehouse/hive_ddl.sql`) après avoir
chargé le CSV nettoyé dans HDFS ; les scripts basculent automatiquement entre
`docker compose run spark-jobs` et `docker run ... maintenance-predictive/spark-jobs:latest`.

## 6. API & interface

- `GET /api/warehouse/summary` : totaux, tables, partitions, stockage, résumé requêtes, contrat de schéma et bloc `validation` (`valid`, `checks`, `issues`). Les totaux dérivables sont recalculés depuis les partitions si absents.
- `GET /api/warehouse/contract` : description statique du contrat (`partition_key`, tables requises, colonnes, champs de totaux).
- `GET /api/warehouse/queries?name=daily_overview` : résultats et SQL des requêtes.
- `GET /api/warehouse/benchmark` : latences, tailles, speedups, checksums, `summary` normalisé, `series` prêtes au graphique et `validation`.
- `GET /api/warehouse/plots` et `GET /api/warehouse/plots/<fichier>.png` : figures PNG, validation des PNG et de `plots_meta.json`.
- Page React `Warehouse` : cartes de synthèse, tables/partitions, graphiques de
  latence et de stockage, onglets de requêtes avec SQL repliable, galerie PNG.

## 7. Tests

```bash
python3 -m pytest -q tests/test_warehouse.py
```

Vérifient le parsing des requêtes SQL nommées, la cohérence des artefacts
committés (partitions = total, requêtes exécutées, checksums du benchmark,
fichiers PNG valides), le contrat `warehouse/contract.py` (totaux dérivés,
colonnes DDL, validation) et les endpoints API (y compris le service des images
et le rejet des traversées de chemin).
