# Machine Learning — prédiction de panne à 30 minutes (Spark MLlib)

Package D : entraînement et évaluation d'un **RandomForestClassifier** Spark MLlib
sur les mesures nettoyées par Pig (`data/clean` local ou `hdfs://namenode:9000/projet/clean`).

## 1. Fenêtres et variables

Les mesures sont agrégées par machine en **fenêtres glissantes de 30 minutes
(pas de 1 minute)** — même contrat que le job Spark Structured Streaming pour
que le modèle puisse être appliqué en flux :

| Capteur | Variables (`{capteur}_{stat}_30m`) |
|---|---|
| température | `temperature_mean_30m`, `temperature_std_30m`, `temperature_max_30m`, `temperature_range_30m` |
| vibration | `vibration_mean_30m`, `vibration_std_30m`, `vibration_max_30m`, `vibration_range_30m` |
| pression | `pression_mean_30m`, `pression_std_30m`, `pression_max_30m`, `pression_range_30m` |

`std` = écart-type population (`stddev_pop`), `range = max − min`.
Seules les fenêtres complètes (début ≥ première mesure, fin ≤ dernière mesure,
au moins 5 mesures) sont conservées.

## 2. Étiquette supervisée

`label = 1` si un épisode de panne **démarre** dans `[window_end, window_end + 30 min)`
(transition `panne 0 → 1`), sinon `0`. Les fenêtres contenant déjà une mesure
`panne = 1` sont exclues : le modèle apprend uniquement à anticiper une panne
à partir de signaux encore sains.

## 3. Split temporel et pondération

- Split chronologique par date : **5 premiers jours en entraînement, 2 derniers en test**
  sur le jeu complet 7 jours. Sur l'échantillon 2 jours : jour 1 / jour 2 (repli).
- Les classes sont fortement déséquilibrées (pannes rares) : poids
  `sqrt(total / classe)` estimés **sur le train uniquement**, plafonnés à
  `--max-weight 30` (30 positifs / 16 790 fenêtres dans l'échantillon → poids
  positif ≈ 23,7, négatif ≈ 1,0).

## 4. Résultats sur l'échantillon (2 jours, 34 130 mesures propres)

| Métrique | Valeur |
|---|---|
| Fenêtres 30 min | 33 712 (120 positives) |
| Train / test | 16 790 (30 pos) / 16 922 (90 pos) |
| AUC ROC | **0,999** |
| AUC PR | **0,928** |
| Exactitude | 0,995 |
| Précision / Rappel / F1 (seuil 0,5) | 1,000 / 0,133 / 0,235 |
| Matrice de confusion (0,5) | TP 12 · FP 0 · FN 78 · TN 16 832 |

Seuils : à 0,2 → rappel 0,66 / précision 1,0 ; à 0,3 → rappel 0,57 / précision
1,0 ; à 0,7 → rappel 0,13 / précision 1,0.

> **Limite honnête de l'échantillon** : sur 2 jours l'entraînement ne contient
> qu'un seul épisode de panne (30 fenêtres positives), d'où un rappel modéré.
> Sur les 7 jours complets (200 pannes, split 5 j / 2 j), le nombre de positifs
> d'entraînement est bien plus élevé et le rappel augmente. Sur ce run, la
> meilleure fenêtre prédite est `M006` 99,94 % (label réel = 1) ; `M001`
> 46,2 % et `M002` 35,0 % restent sous le seuil de 0,5.

Variables les plus importantes : `pression_mean_30m` (37 %),
`pression_max_30m` (25 %), `vibration_max_30m` (12 %),
`vibration_mean_30m` (8 %), `temperature_mean_30m` (7 %).

## 5. Fichiers

| Fichier | Rôle |
|---|---|
| `ml/features.py` | contrat de features partagé (pur Python) : définitions, vecteur, label 30 min, split/anti-fuite, poids de classes, validation de manifeste ; lecture CSV propre, fenêtres 30 min, pondération et split temporel Spark |
| `ml/spark_ml.py` | job Spark MLlib : Pipeline (VectorAssembler + RandomForest), évaluation, artefacts |
| `ml/score_batch.py` | scoring batch hors-ligne avec le PipelineModel sauvegardé (helpers purs + entrée Spark) → `batch_predictions.json`, `batch_scoring_summary.json` |
| `ml/parity_check.py` | validateur de parité features hors-ligne / streaming (Python pur) → `feature_parity.json` (8 contrôles : contrat, manifeste, fenêtres, ordre du vecteur, bornes, valeurs finies) |
| `ml/postprocess.py` | helpers purs Python (métriques, niveaux de risque, résumé prédictions) |
| `data/artifacts/model_metrics.json` | métriques, seuils, importances, résumé des prédictions |
| `data/artifacts/feature_parity.json` | parité hors-ligne / streaming : 16 495 fenêtres, 12 machines, écart max 0,0 (échantillon 5 000 lignes) |
| `data/artifacts/predictions.json` | top 200 fenêtres de test triées par probabilité (avec `actual_label`) |
| `models/random_forest/` | PipelineModel sauvegardé (non versionné, créé par `run_ml.sh`) |
| `backend/app/routers/naoufal.py` | `/api/model` (+ `contract`, `manifest`, `validation`), `/api/model/features` (+ `feature_names`, `definitions`, `deployment`, `min_count`, `parity`, `parity_available`), `/api/predictions` (filtres/tri/pagination), `/api/predictions/summary` |
| `data/artifacts/model_contract_validation.json` | rapport de validation du manifeste contre le contrat (écrit par `spark_ml.py`, 22 contrôles) |
| `frontend/src/pages/Predictions.jsx` | tableau de bord : métriques, matrice de confusion, seuils, importances, prédictions |

## 6. Exécution

```bash
# 1) Nettoyage Pig → data/clean (et HDFS /projet/clean)
make pig

# 2) Entraînement + évaluation dans le conteneur spark-jobs (image PySpark 3.5)
bash deploy/scripts/run_ml.sh

# Variantes
TRAIN_DAYS=5 TREES=150 MAX_DEPTH=10 bash deploy/scripts/run_ml.sh
ML_INPUT=hdfs://namenode:9000/projet/clean bash deploy/scripts/run_ml.sh
```

Le script monte le dépôt dans le conteneur `spark-jobs`, exécute
`spark-submit --master local[2]` avec `spark.sql.session.timeZone=UTC` (pour que
les dates de fenêtres correspondent aux timestamps), écrit le modèle dans
`models/random_forest` et les JSON dans `data/artifacts/`, puis restaure le
propriétaire des fichiers côté hôte.

`make ml` lance ce script. Le modèle sauvegardé est ensuite chargé par
`streaming/spark_streaming.py --model-path /app/models/random_forest` pour les
prédictions en flux, et par `ml/score_batch.py` pour le scoring batch :

```bash
# Scoring batch (mêmes features 30 min, seuil et limite configurables)
bash deploy/scripts/run_score_batch.sh
SCORE_LIMIT=200 SCORE_THRESHOLD=0.5 bash deploy/scripts/run_score_batch.sh
```

Le manifeste `model_manifest.json` inclut le bloc `feature_contract` et
`deployment`. `validate_model_contract(manifest, metrics)` vérifie le schéma, les
12 features exactes, la fenêtre 30 min / pas 1 min, le label 30 min, le split
sans fuite, les poids de classes et la cohérence des métriques ; `spark_ml.py`
écrit `model_contract_validation.json` et renvoie le code 3 si le contrat est
invalide. `score_batch.py` vérifie le contrat de features du manifeste modèle
(`model_manifest.json`), écrit `batch_predictions.json` trié par probabilité et
`batch_scoring_summary.json` (comptes par niveau de risque, positifs prédits,
matrice de confusion si `actual_label` est présent).

## 7. Tests

```bash
python3 -m pytest -q tests/test_ml.py
```

Ils vérifient les helpers de post-traitement, la cohérence des artefacts
committés (12 variables, matrice de confusion = taille du test, probabilités
triées), le contrat de features du scoring batch (`score_batch.py`), la parité
features hors-ligne / streaming (`parity_check.py` + `feature_parity.json`) et
les endpoints API (cas rempli, filtres/tri/pagination, `parity_available` et cas
vide).
