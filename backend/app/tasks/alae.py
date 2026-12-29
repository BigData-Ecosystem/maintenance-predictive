"""Tâches pipeline — domaine V2 Batch Processing & MapReduce (Alae).

Nettoyage Pig, statistiques Hadoop Streaming et export vérifié des artefacts.
"""
from __future__ import annotations

OWNER = {
    "id": "alae",
    "name": "Alae Moussalaachiri",
    "area": "Batch & Machines",
    "role": "V2 Batch Processing & MapReduce",
}

TASKS = [
    {
        "id": "pig_clean",
        "title": "Nettoyage Pig",
        "description": "Pig /projet/raw → /projet/clean puis export data/clean/clean.csv.",
        "owner": "alae",
        "area": "Batch & Machines",
        "command": ["bash", "-c", "bash deploy/scripts/run_pig.sh && bash deploy/scripts/export_clean.sh"],
    },
    {
        "id": "mapreduce_stats",
        "title": "Statistiques MapReduce",
        "description": "Hadoop Streaming (mapper/reducer) → /projet/stats puis export des artefacts.",
        "owner": "alae",
        "area": "Batch & Machines",
        "command": ["bash", "-c", "bash deploy/scripts/run_mapreduce.sh && bash deploy/scripts/export_batch_artifacts.sh"],
    },
    {
        "id": "export_batch",
        "title": "Exporter les artefacts batch",
        "description": "Manifeste + checksums + vérification des sorties HDFS (19/19).",
        "owner": "alae",
        "area": "Batch & Machines",
        "command": ["bash", "deploy/scripts/export_batch_artifacts.sh"],
    },
]
