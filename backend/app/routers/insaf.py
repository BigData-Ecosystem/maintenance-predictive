from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

from fastapi import APIRouter

from app.artifacts import ARTIFACTS_DIR, read_json

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import contracts  # noqa: E402
from generator import quality_audit  # noqa: E402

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
    generator = read_json("generator_summary.json", {})
    cleaning = read_json("cleaning_summary.json", {})
    audit = read_json("quality_audit.json", {})
    warehouse_validation = read_json("warehouse_validation.json", {})
    report = quality_audit.build_quality_report(
        audit,
        generator=generator,
        cleaning=cleaning,
        warehouse_validation=warehouse_validation,
    )
    return {
        "generator": generator,
        "cleaning": cleaning,
        "audit": audit,
        "warehouse_validation": warehouse_validation,
        "report": report,
        "valid": report["valid"],
        "issues": report["issues"],
    }


@router.get("/dataset1")
def get_dataset1():
    return read_json("dataset1_profile.json", {})


def _manifest() -> dict[str, Any]:
    raw = read_json("ingest_manifest.json", {})
    return raw if isinstance(raw, dict) else {}


def _manifest_checks(manifest: dict[str, Any]) -> list[str]:
    if not manifest:
        return ["ingest_manifest.json absent"]
    return contracts.validate_manifest_shape(manifest)


@router.get("/ingest/manifest")
def ingest_manifest() -> dict[str, Any]:
    manifest = _manifest()
    issues = _manifest_checks(manifest)
    return {
        "available": bool(manifest),
        "valid": bool(manifest) and not issues,
        "issues": issues,
        "manifest": manifest,
    }


@router.get("/ingest/summary")
def ingest_summary() -> dict[str, Any]:
    manifest = _manifest()
    issues = _manifest_checks(manifest)
    summary = manifest.get("summary") if isinstance(manifest.get("summary"), dict) else {}
    return {
        "available": bool(manifest),
        "valid": bool(manifest) and not issues,
        "issues": issues,
        "schema": manifest.get("schema", []),
        "hdfs_dir": manifest.get("hdfs_dir", ""),
        "pattern": manifest.get("pattern", ""),
        "files": len(manifest.get("files", [])) if isinstance(manifest.get("files"), list) else 0,
        "summary": summary,
        "contract": manifest.get("contract", {}),
        "upload": manifest.get("upload", {}),
        "file_list": [
            {
                "name": f.get("name"),
                "bytes": f.get("bytes"),
                "rows": f.get("rows"),
                "invalid_rows": f.get("invalid_rows"),
                "failure_rows": f.get("failure_rows"),
                "sha256": f.get("sha256"),
                "target": f.get("target"),
            }
            for f in (manifest.get("files") or [])
            if isinstance(f, dict)
        ],
    }


@router.get("/ingest/status")
def ingest_status() -> dict[str, Any]:
    manifest = _manifest()
    issues = _manifest_checks(manifest)
    contract = manifest.get("contract") if isinstance(manifest.get("contract"), dict) else {}
    upload = manifest.get("upload") if isinstance(manifest.get("upload"), dict) else {}
    summary = manifest.get("summary") if isinstance(manifest.get("summary"), dict) else {}
    return {
        "available": bool(manifest),
        "ready": bool(manifest) and not issues and bool(upload.get("ok", True)),
        "issues": issues,
        "rows": int(summary.get("rows", 0) or 0),
        "bytes": int(summary.get("bytes", 0) or 0),
        "files": int(summary.get("files", 0) or 0),
        "rows_contract_ok": bool(contract.get("rows_at_least_expected", True)),
        "uploaded": upload,
        "artifacts_dir": str(ARTIFACTS_DIR),
    }
