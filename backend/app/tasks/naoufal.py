"""Tâches pipeline — domaine V4 Machine Learning (Naoufal).

Entraînement Random Forest MLlib, scoring batch et contrôle de parité features.
"""
from __future__ import annotations

OWNER = {
    "id": "naoufal",
    "name": "Naoufal El Ouahabi",
    "area": "ML & Prédictions",
    "role": "V4 Machine Learning",
}

TASKS = [
    {
        "id": "ml_train",
        "title": "Entraîner le modèle",
        "description": "Random Forest MLlib (features 30 min, split temporel) → modèle + manifeste.",
        "owner": "naoufal",
        "area": "ML & Prédictions",
        "command": ["bash", "deploy/scripts/run_ml.sh"],
    },
    {
        "id": "score_batch",
        "title": "Scoring batch",
        "description": "Applique le PipelineModel sauvegardé aux fenêtres de test (500 prédictions).",
        "owner": "naoufal",
        "area": "ML & Prédictions",
        "command": ["bash", "deploy/scripts/run_score_batch.sh"],
    },
    {
        "id": "parity_check",
        "title": "Parité features offline / streaming",
        "description": "Recalcule les fenêtres 30 min et compare les deux chemins de vecteurs.",
        "owner": "naoufal",
        "area": "ML & Prédictions",
        "command": [
            "python3", "ml/parity_check.py",
            "--input", "data/raw", "--max-rows", "5000",
            "--manifest", "data/artifacts/model_manifest.json",
            "--output", "data/artifacts/feature_parity.json",
        ],
    },
]
