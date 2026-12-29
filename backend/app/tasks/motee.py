"""Tâches pipeline — domaine V5 Real-time Streaming & HBase (Motee).

Émission du flux, push HDFS, tables HBase et job Spark Structured Streaming.
"""
from __future__ import annotations

OWNER = {
    "id": "motee",
    "name": "Motee Ibnmrabet",
    "area": "Temps réel & HBase",
    "role": "V5 Real-time Streaming & HBase",
}

TASKS = [
    {
        "id": "stream_demo",
        "title": "Émettre le flux temps réel",
        "description": "Fichiers CSV atomiques (.tmp → .csv) avec doublons, manquants et retards.",
        "owner": "motee",
        "area": "Temps réel & HBase",
        "command": ["bash", "-c", "STREAM_VALIDATE=1 STREAM_STEPS=60 STREAM_BATCH_SECONDS=0 LATE_EVERY=15 bash deploy/scripts/stream_demo.sh"],
    },
    {
        "id": "hbase_setup",
        "title": "Créer les tables HBase",
        "description": "Tables machine_state, alerts et predictions via Thrift.",
        "owner": "motee",
        "area": "Temps réel & HBase",
        "command": ["bash", "deploy/scripts/setup_hbase.sh"],
    },
    {
        "id": "streaming_job",
        "title": "Lancer Spark Structured Streaming",
        "description": "Alertes 5 min, état HBase et prédictions 30 min (HBase + JSON de secours).",
        "owner": "motee",
        "area": "Temps réel & HBase",
        "command": ["bash", "-c", "RUN_SECONDS=45 RESET_CHECKPOINTS=1 USE_HBASE=1 SPARK_LOG_LEVEL=ERROR bash deploy/scripts/run_streaming.sh"],
        "long": True,
    },
    {
        "id": "stream_hdfs",
        "title": "Pousser le flux vers HDFS",
        "description": "Copie des fichiers complets vers /projet/stream (SHA-256 vérifié).",
        "owner": "motee",
        "area": "Temps réel & HBase",
        "command": ["bash", "deploy/scripts/stream_to_hdfs.sh", "data/stream"],
    },
]
