# Traitement batch (Pig + MapReduce)

## 1. Nettoyage Pig (`pig/clean.pig`)
- Charge `/projet/raw` (CSV brut) avec typage explicite.
- Retire l'entête, les `machine_id`/`event_time` nuls ou mal formés.
- Retire les valeurs manquantes et impossibles (bornes physiques).
- Supprime les doublons exacts avec `DISTINCT`.
- Écrit `/projet/clean` et les comptages `raw`, `valid`, `clean` dans `/projet/counts`.

```bash
bash deploy/scripts/run_pig.sh
bash deploy/scripts/export_batch_artifacts.sh
```

## 2. Statistiques MapReduce (`mapreduce/mapper.py`, `reducer.py`)
Hadoop Streaming en Python :
- clé = `machine_id,date`
- valeurs = température, vibration, pression, panne
- le reducer calcule : nombre de mesures, min, max, moyenne des 3 capteurs,
  nombre de pannes et taux de panne par machine et par jour.

```bash
bash deploy/scripts/run_mapreduce.sh
bash deploy/scripts/export_batch_artifacts.sh
```

## 3. Mode local (tests / CI, sans cluster)
`mapreduce/local_pipeline.py` applique exactement les mêmes règles de nettoyage
et fait passer les lignes dans `mapper.py` puis `reducer.py`. Il produit les
mêmes artefacts JSON/CSV dans `data/artifacts/`.

```bash
python3 mapreduce/local_pipeline.py --input data/sample/raw --artifacts data/artifacts
```
