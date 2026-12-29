"""Registre des tâches pipeline regroupées par rôle (5 domaines).

Chaque module membre expose OWNER (identité/rôle) et TASKS (actions exécutables
depuis la console web). L'ordre officiel du pipeline complet est défini ici.
"""
from __future__ import annotations

from app.tasks import alae, insaf, motee, naoufal, yassmine

OWNER_MODULES = (insaf, alae, yassmine, naoufal, motee)

OWNERS = [module.OWNER for module in OWNER_MODULES]
TASKS = [task for module in OWNER_MODULES for task in module.TASKS]
TASKS_BY_ID = {task["id"]: task for task in TASKS}

# Séquence complète, dans l'ordre validé de bout en bout.
FULL_PIPELINE = [
    "generate_sample",
    "ingest_hdfs",
    "pig_clean",
    "mapreduce_stats",
    "warehouse_build",
    "quality_audit",
    "ml_train",
    "score_batch",
    "benchmark",
    "parity_check",
    "stream_demo",
    "hbase_setup",
    "streaming_job",
    "stream_hdfs",
]

FULL_PIPELINE_FULL = ["generate_full"] + FULL_PIPELINE[1:]

# Jeu importé depuis la console : pas de génération, audit qualité en premier.
UPLOAD_PIPELINE = ["quality_audit"] + [
    step for step in FULL_PIPELINE[1:] if step != "quality_audit"
]


def pipeline_steps(mode: str = "sample") -> list[str]:
    if mode == "full":
        return list(FULL_PIPELINE_FULL)
    if mode == "upload":
        return list(UPLOAD_PIPELINE)
    return list(FULL_PIPELINE)
