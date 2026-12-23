"""Pure-Python model manifest builder shared by ml/spark_ml.py and tests."""
from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path
from typing import Any

MANIFEST_SCHEMA = "maintenance-predictive.model-manifest/v1"
DEPLOYMENT_DEFAULTS = {
    "default_threshold": 0.5,
    "risk_levels": {"élevé": 0.7, "moyen": 0.4, "faible": 0.0},
    "feature_window": "30 minutes",
    "feature_slide": "1 minute",
    "label_horizon_minutes": 30,
}


def sha256_file(path: Path) -> str | None:
    p = Path(path)
    if not p.is_file():
        return None
    digest = hashlib.sha256()
    with p.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def build_model_manifest(
    metrics: dict[str, Any],
    model_path: str | Path,
    artifacts_dir: str | Path | None = None,
    extra_artifacts: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Describe a trained model and checksum its distributed artifacts."""
    dataset = metrics.get("dataset") if isinstance(metrics.get("dataset"), dict) else {}
    label = metrics.get("label") if isinstance(metrics.get("label"), dict) else {}
    params = metrics.get("params") if isinstance(metrics.get("params"), dict) else {}
    raw_metrics = metrics.get("metrics") if isinstance(metrics.get("metrics"), dict) else {}
    art = Path(artifacts_dir) if artifacts_dir else None
    model_p = Path(str(model_path))

    artifact_names = {
        "metrics": "model_metrics.json",
        "predictions": "predictions.json",
    }
    if extra_artifacts:
        artifact_names.update({str(k): str(v) for k, v in extra_artifacts.items()})
    artifacts: dict[str, Any] = {}
    for key, name in artifact_names.items():
        path = (art / name) if art else Path(name)
        artifacts[key] = {
            "name": name,
            "path": str(path),
            "sha256": sha256_file(path),
            "present": path.is_file(),
        }

    persisted = model_p.exists()
    model_kind = "directory" if model_p.is_dir() else ("file" if model_p.is_file() else "absent")
    model_files = []
    if model_p.is_dir():
        model_files = sorted(str(p.relative_to(model_p)) for p in model_p.rglob("*") if p.is_file())
    manifest = {
        "schema": MANIFEST_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "model": {
            "type": metrics.get("model", "RandomForestClassifier (Spark MLlib)"),
            "path": str(model_path),
            "persisted": bool(persisted),
            "kind": model_kind,
            "files": model_files,
        },
        "feature_contract": {
            "features": list(dataset.get("features") or []),
            "feature_count": len(dataset.get("features") or []),
            "feature_window": params.get("featureWindow", "30 minutes"),
            "feature_slide": params.get("featureSlide", "1 minute"),
            "min_count": params.get("minCount", 5),
        },
        "label": {
            "name": label.get("name", "panne_30min"),
            "horizon_minutes": label.get("horizon_minutes", 30),
            "definition": label.get("definition", ""),
        },
        "training": {
            "params": params,
            "source_rows_clean": dataset.get("source_rows_clean"),
            "feature_windows": dataset.get("feature_windows"),
            "feature_positives": dataset.get("feature_positives"),
            "train_rows": dataset.get("train_rows"),
            "train_positives": dataset.get("train_positives"),
            "test_rows": dataset.get("test_rows"),
            "test_positives": dataset.get("test_positives"),
            "split": dataset.get("split", {}),
        },
        "evaluation": {
            "metrics": raw_metrics,
            "confusion_matrix": raw_metrics.get("confusion_matrix", {}),
            "thresholds": metrics.get("thresholds", []),
            "feature_importance": metrics.get("feature_importance", []),
        },
        "deployment": dict(DEPLOYMENT_DEFAULTS),
        "artifacts": artifacts,
    }
    return manifest


def write_model_manifest(
    metrics: dict[str, Any],
    model_path: str | Path,
    artifacts_dir: str | Path,
    extra_artifacts: dict[str, str] | None = None,
) -> tuple[dict[str, Any], Path]:
    art = Path(artifacts_dir)
    art.mkdir(parents=True, exist_ok=True)
    manifest = build_model_manifest(metrics, model_path, artifacts_dir=art, extra_artifacts=extra_artifacts)
    out = art / "model_manifest.json"
    out.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    return manifest, out
