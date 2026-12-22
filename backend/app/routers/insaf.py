from fastapi import APIRouter

from app.artifacts import read_json

router = APIRouter(prefix="/api", tags=["Données et générateur"])

PIPELINE = [
    {"step": 1, "name": "Génération", "tool": "Python", "owner": "insaf",
     "detail": "Dataset #1 calibré → 200 machines, 10 s, 7 jours (~12M lignes) + flux direct"},
    {"step": 2, "name": "Stockage brut", "tool": "HDFS", "owner": "insaf",
     "detail": "CSV conservés tels quels dans /projet/raw et /projet/stream"},
    {"step": 3, "name": "Nettoyage", "tool": "Pig", "owner": "alae",
     "detail": "Doublons, valeurs impossibles et manquantes → /projet/clean"},
    {"step": 4, "name": "Statistiques", "tool": "MapReduce", "owner": "alae",
     "detail": "Hadoop Streaming : min, max, moyenne, pannes par machine et par jour"},
    {"step": 5, "name": "Entrepôt", "tool": "Hive / Parquet", "owner": "yassmine",
     "detail": "Tables Parquet partitionnées par date + requêtes et benchmarks"},
    {"step": 6, "name": "Prédiction", "tool": "Spark MLlib", "owner": "naoufal",
     "detail": "Random Forest : panne dans les 30 prochaines minutes"},
    {"step": 7, "name": "Temps réel", "tool": "Spark Streaming", "owner": "motee",
     "detail": "Watermark 10 min, fenêtres 5 min glissantes, alertes + modèle"},
    {"step": 8, "name": "Consultation", "tool": "HBase + API", "owner": "motee",
     "detail": "État des machines, alertes et prédictions consultables"},
]


@router.get("/overview")
def get_overview():
    return {
        "generator": read_json("generator_summary.json", {}),
        "dataset1_profile": read_json("dataset1_profile.json", {}),
        "cleaning": read_json("cleaning_summary.json", {}),
        "stats": read_json("batch_summary.json", {}),
        "model": read_json("model_metrics.json", {}),
        "alerts": read_json("alerts_summary.json", {}),
        "benchmark": read_json("benchmark.json", {}),
        "pipeline": PIPELINE,
    }


@router.get("/quality")
def get_quality():
    return {
        "generator": read_json("generator_summary.json", {}),
        "cleaning": read_json("cleaning_summary.json", {}),
    }


@router.get("/dataset1")
def get_dataset1():
    return read_json("dataset1_profile.json", {})
