"""Tâches pipeline — domaine V3 Warehouse, SQL & Performance (Yassmine).

Construction de l'entrepôt Parquet partitionné + benchmark des formats.
"""
from __future__ import annotations

OWNER = {
    "id": "yassmine",
    "name": "Yassmine Hanjaf",
    "area": "Entrepôt & Benchmarks",
    "role": "V3 Warehouse, SQL & Performance",
}

TASKS = [
    {
        "id": "warehouse_build",
        "title": "Construire l'entrepôt",
        "description": "Tables Parquet partitionnées dt + machine_daily, 6 requêtes SQL, validations.",
        "owner": "yassmine",
        "area": "Entrepôt & Benchmarks",
        "command": ["bash", "deploy/scripts/run_warehouse.sh"],
    },
    {
        "id": "benchmark",
        "title": "Benchmark des formats",
        "description": "CSV vs Parquet vs Parquet partitionné : latences, checksums, gains + graphiques.",
        "owner": "yassmine",
        "area": "Entrepôt & Benchmarks",
        "command": ["bash", "deploy/scripts/run_benchmark.sh"],
    },
]
