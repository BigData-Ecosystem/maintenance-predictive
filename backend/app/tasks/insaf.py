"""Tâches pipeline — domaine V1 Data Platform & Quality (Insaf).

Génération des données calibrées, ingestion HDFS vérifiée et audit qualité.
"""
from __future__ import annotations

OWNER = {
    "id": "insaf",
    "name": "Insaf Saouiki",
    "area": "Données & Qualité",
    "role": "V1 Data Platform & Quality",
}

TASKS = [
    {
        "id": "generate_sample",
        "title": "Générer un échantillon",
        "description": "12 machines, 2 jours, pas de 60 s → data/raw + résumé générateur.",
        "owner": "insaf",
        "area": "Données & Qualité",
        "mode": "sample",
        "command": [
            "bash", "-c",
            "rm -f data/raw/raw_*.csv && python3 generator/generate.py --machines 12 --days 2 --interval 60 --output data/raw --mode sample",
        ],
    },
    {
        "id": "generate_full",
        "title": "Générer le jeu complet",
        "description": "200 machines, 7 jours, pas de 10 s (~12,1 M lignes) → data/raw.",
        "owner": "insaf",
        "area": "Données & Qualité",
        "mode": "full",
        "command": [
            "bash", "-c",
            "rm -f data/raw/raw_*.csv && python3 generator/generate.py --machines 200 --days 7 --interval 10 --output data/raw --mode full",
        ],
        "long": True,
    },
    {
        "id": "ingest_hdfs",
        "title": "Ingérer vers HDFS",
        "description": "Manifeste SHA-256 + upload atomique vérifié vers /projet/raw.",
        "owner": "insaf",
        "area": "Données & Qualité",
        "command": ["bash", "deploy/scripts/load_hdfs.sh"],
    },
    {
        "id": "quality_audit",
        "title": "Audit qualité",
        "description": "Contrôles qualité (21 contrôles) sur les CSV bruts et le résumé générateur.",
        "owner": "insaf",
        "area": "Données & Qualité",
        "command": ["bash", "deploy/scripts/run_quality_audit.sh"],
        "env": {"QUALITY_INPUT": "/app/data/raw", "QUALITY_ENGINE": "local"},
    },
]
