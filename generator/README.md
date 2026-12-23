# Générateur de données — Dataset #1 augmenté

## Source
Dataset #1 : `ziya07/smart-manufacturing-iot-cloud-monitoring-dataset` (CC0).
Le profil extrait est dans `dataset1_profile.json` (100 000 lignes, 50 machines,
colonnes `timestamp, machine_id, temperature, vibration, pressure...`).
Ses plages absolues (vibration médiane ~50 avec valeurs négatives, pas de cadence
régulière) ne correspondent pas à l'usine du projet ; le générateur garde la
structure et les modes de panne comme référence, puis calibre les valeurs :

| Mesure | État normal | Dégradation (1–4 h avant panne) | Panne (`panne=1`) |
|---|---|---|---|
| Température | ~60 °C | +22 à +38 °C | plateau dégradé |
| Vibration | ~2 mm/s | +4,5 à +7,5 mm/s | plateau dégradé |
| Pression | ~5 bar | −1,6 à −2,4 bar | plateau dégradé |

Le générateur ajoute aussi des **doublons** (0,5 %), des **valeurs manquantes**
(0,4 % des cellules capteur) et mélange l'ordre des lignes.

## Sortie historique (batch)
```bash
# Jeu complet : 200 machines x 7 jours x 10 s = 12 096 000 lignes
python3 generator/generate.py --machines 200 --days 7 --interval 10 \
  --output data/raw --mode full --summary data/artifacts/generator_summary.json

# Échantillon de développement
python3 generator/generate.py --machines 12 --days 2 --interval 60 \
  --output data/sample/raw --mode sample --ensure-failures \
  --summary data/artifacts/generator_summary_sample.json
```

Colonnes CSV : `machine_id, event_time, temperature, vibration, pression, panne`.
Chaque résumé inclut un bloc `calibration` (moyennes normales/pannes, deltas de
dégradation, `calibrated` booléen, statistiques par jour) et l'empreinte SHA-256
de chaque fichier écrit.

## Audit de qualité (Naoufal — slice V1)
```bash
# Moteur local (Python seul) ou spark (dans l'image spark-jobs)
python3 generator/quality_audit.py --input data/sample/raw \
  --summary data/artifacts/generator_summary_sample.json \
  --output data/artifacts/quality_audit.json --engine local

# Dans Docker (défaut spark) : make quality-audit
bash deploy/scripts/run_quality_audit.sh
```
L'audit réconcilie le résumé générateur (`rows`, fichiers, dates, calibration),
les CSV bruts (schéma, identifiants machines, bornes capteurs, timestamps,
doublons, cellules manquantes) et les empreintes SHA-256 par fichier. Les
contrôles sont observables dans `data/artifacts/quality_audit.json` et exposés
par `/api/quality` dans le bloc `report` (les clés brutes `audit` et
`warehouse_validation` restent inchangées). Sur les anciens résumés sans
`calibration`/`sha256`, ces contrôles sont marqués `skipped`, pas en échec.

## Flux en direct — métadonnées et validation (Motee — slice V1)
```bash
python3 generator/stream.py --output data/stream --machines 5 --steps 120 \
  --batch-seconds 0.5 --target-machine M001 --metadata data/runtime/stream_meta.json
```
Les fichiers sont d'abord écrits en `.csv.tmp` puis renommés atomiquement en `.csv`.
Le scénario démo fait dégrader `M001` (température/vibration/pression) puis tomber en panne.
Des doublons, valeurs manquantes et mesures en retard (> watermark 10 min) sont injectés.

Le résumé JSON est lui aussi écrit atomiquement (`*.tmp` → remplacement) et
contient les compteurs d'injection (`duplicates_injected`,
`missing_cells_injected`, `late_events_injected`, `failure_rows`), la timeline
et `files_detail` (nom, lignes, octets, SHA-256 par fichier). `STREAM_VALIDATE=1
bash deploy/scripts/stream_demo.sh` ou `python3 generator/stream.py
--validate-dir data/stream --metadata data/runtime/stream_meta.json
--validation-output data/runtime/stream_validation.json` vérifient le flux
(présence des CSV, absence de `.tmp`, schéma, lignes, doublons/manquants/retards,
SHA-256 et réconciliation avec les métadonnées) en 20 contrôles avec code
retour 0/3.

## Profilage de Dataset #1
```bash
python3 generator/profile_dataset.py /chemin/smart_manufacturing_data.csv \
  --output generator/dataset1_profile.json

# Valider un profil déjà généré (sans CSV source)
python3 generator/profile_dataset.py --validate data/artifacts/dataset1_profile.json
```
La validation vérifie la structure du profil (lignes/machines, colonnes,
distribution des libellés, ordre des quantiles capteurs et bloc
`calibration_for_project`). `--report chemin.json` écrit le rapport détaillé.
