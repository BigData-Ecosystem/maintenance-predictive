"""Tests for the ML post-processing helpers and the ML/predictions API."""
import importlib.util
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

_spec = importlib.util.spec_from_file_location("ml_postprocess", ROOT / "ml" / "postprocess.py")
postprocess = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(postprocess)


def test_risk_level_thresholds():
    assert postprocess.risk_level(0.9) == "élevé"
    assert postprocess.risk_level(0.7) == "élevé"
    assert postprocess.risk_level(0.55) == "moyen"
    assert postprocess.risk_level(0.4) == "moyen"
    assert postprocess.risk_level(0.1) == "faible"


def test_classification_metrics_values():
    m = postprocess.classification_metrics(tp=92, fp=1, fn=238, tn=15681)
    assert m["precision"] == round(92 / 93, 6)
    assert m["recall"] == round(92 / 330, 6)
    assert m["specificity"] == round(15681 / 15682, 6)
    assert m["accuracy"] == round((92 + 15681) / 16012, 6)
    assert 0 < m["f1"] < 1

    empty = postprocess.classification_metrics(0, 0, 0, 0)
    assert empty["accuracy"] == 0.0 and empty["f1"] == 0.0


def test_summarize_predictions():
    rows = [
        {"machine_id": "M006", "probability": 0.98, "prediction": 1, "actual_label": 1, "risk_level": "élevé", "window_end": "2026-12-23 18:30:00"},
        {"machine_id": "M006", "probability": 0.5, "prediction": 1, "actual_label": 0, "risk_level": "moyen", "window_end": "2026-12-23 18:29:00"},
        {"machine_id": "M002", "probability": 0.1, "prediction": 0, "actual_label": 0, "risk_level": "faible", "window_end": "2026-12-23 18:28:00"},
    ]
    s = postprocess.summarize_predictions(rows)
    assert s["total"] == 3
    assert s["machines"] == 2
    assert s["high_risk"] == 1
    assert s["medium_risk"] == 1
    assert s["low_risk"] == 1
    assert s["high_risk_machines"] == ["M006"]
    assert s["predicted_positives"] == 2
    assert s["actual_positives"] == 1
    assert s["top_prediction"]["machine_id"] == "M006"
    assert postprocess.summarize_predictions([])["top_prediction"] is None


def test_committed_ml_artifacts_are_consistent():
    metrics_path = ROOT / "data" / "artifacts" / "model_metrics.json"
    predictions_path = ROOT / "data" / "artifacts" / "predictions.json"
    metrics = json.loads(metrics_path.read_text(encoding="utf-8"))
    predictions = json.loads(predictions_path.read_text(encoding="utf-8"))
    assert len(metrics["dataset"]["features"]) == 12
    assert len(metrics["feature_importance"]) == 12
    assert abs(sum(f["importance"] for f in metrics["feature_importance"]) - 1.0) < 1e-3
    cm = metrics["metrics"]["confusion_matrix"]
    assert cm["tp"] + cm["fp"] + cm["fn"] + cm["tn"] == metrics["dataset"]["test_rows"]
    assert {"auc_roc", "auc_pr", "precision", "recall", "f1", "accuracy"} <= set(metrics["metrics"])
    assert metrics["thresholds"]
    assert predictions
    first = predictions[0]
    assert {"machine_id", "window_start", "window_end", "probability", "prediction", "actual_label", "risk_level"} <= set(first)
    probs = [p["probability"] for p in predictions]
    assert probs == sorted(probs, reverse=True)


def test_ml_api_endpoints(tmp_path, monkeypatch):
    metrics = {
        "model": "RandomForestClassifier (Spark MLlib)",
        "generated_at": "2026-12-22 17:00:00",
        "dataset": {
            "features": [f"f{i}" for i in range(12)],
            "train_rows": 100,
            "test_rows": 50,
            "train_positives": 5,
            "test_positives": 10,
            "split": {"strategy": "temporal_dates", "train_dates": ["2026-12-22"], "test_dates": ["2026-12-23"]},
        },
        "label": {"name": "panne_30min", "horizon_minutes": 30},
        "params": {"numTrees": 100, "maxDepth": 8, "weight": {"weights": {"0": 1.0, "1": 4.5}, "counts": {"0": 95, "1": 5}}},
        "metrics": {
            "accuracy": 0.96,
            "precision": 0.9,
            "recall": 0.5,
            "f1": 0.64,
            "specificity": 0.99,
            "auc_roc": 0.88,
            "auc_pr": 0.83,
            "confusion_matrix": {"tp": 5, "fp": 1, "fn": 5, "tn": 39},
        },
        "thresholds": [{"threshold": 0.5, "tp": 5, "fp": 1, "fn": 5, "tn": 39, "accuracy": 0.96, "precision": 0.9, "recall": 0.5, "f1": 0.64, "specificity": 0.99}],
        "feature_importance": [{"feature": f"f{i}", "importance": round(1 / 12, 6)} for i in range(12)],
        "predictions_summary": {"total": 2},
    }
    predictions = [
        {"key": "M006#1", "machine_id": "M006", "window_start": "2026-12-23 18:00:00", "window_end": "2026-12-23 18:30:00", "probability": 0.93, "prediction": 1, "actual_label": 1, "risk_level": "élevé", "count": 30},
        {"key": "M002#2", "machine_id": "M002", "window_start": "2026-12-23 17:00:00", "window_end": "2026-12-23 17:30:00", "probability": 0.45, "prediction": 0, "actual_label": 0, "risk_level": "moyen", "count": 30},
    ]
    (tmp_path / "model_metrics.json").write_text(json.dumps(metrics), encoding="utf-8")
    (tmp_path / "predictions.json").write_text(json.dumps(predictions), encoding="utf-8")

    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)

    res = client.get("/api/model")
    assert res.status_code == 200
    body = res.json()
    assert body["available"] is True
    assert body["metrics"]["auc_roc"] == 0.88
    assert len(body["thresholds"]) == 1
    assert body["predictions_summary"]["total"] == 2
    assert body["predictions_summary"]["high_risk"] == 1
    assert body["predictions_summary"]["top_prediction"]["machine_id"] == "M006"

    res = client.get("/api/model/features")
    assert res.status_code == 200
    f = res.json()
    assert f["available"] is True
    assert len(f["features"]) == 12
    assert f["label"]["horizon_minutes"] == 30
    assert f["split"]["strategy"] == "temporal_dates"

    res = client.get("/api/predictions")
    assert res.status_code == 200
    p = res.json()
    assert p["total"] == 2
    assert p["total_unfiltered"] == 2
    assert p["predictions"][0]["machine_id"] == "M006"

    res = client.get("/api/predictions?risk_level=élevé&machine_id=M006&actual_label=1")
    assert res.status_code == 200
    assert res.json()["total"] == 1

    res = client.get("/api/predictions?min_probability=0.5")
    assert res.status_code == 200
    assert res.json()["total"] == 1
    assert res.json()["predictions"][0]["probability"] == 0.93

    res = client.get("/api/predictions/summary")
    assert res.status_code == 200
    s = res.json()
    assert s["available"] is True
    assert s["metrics"]["accuracy"] == 0.96
    assert s["summary"]["medium_risk"] == 1
    assert s["summary"]["high_risk_machines"] == ["M006"]


def test_ml_api_empty_artifacts(tmp_path, monkeypatch):
    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)
    res = client.get("/api/model")
    assert res.status_code == 200
    body = res.json()
    assert body["available"] is False
    assert body["metrics"] == {}
    assert len(body["dataset"]["features"]) == 12

    res = client.get("/api/model/features")
    assert res.status_code == 200
    assert res.json()["features"] == []
    assert len(res.json()["feature_columns"]) == 12

    res = client.get("/api/predictions")
    assert res.status_code == 200
    assert res.json()["total"] == 0
    assert res.json()["available"] is False

    res = client.get("/api/predictions/summary")
    assert res.status_code == 200
    assert res.json()["available"] is False
    assert res.json()["summary"]["total"] == 0
