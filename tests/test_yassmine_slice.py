"""Tests for Yassmine's V3 primary (warehouse/SQL/summary) and peer slices.

Covers the warehouse summary contract, calibrated generator, Spark batch
scoring helpers, predictions API filters/sort/pagination and realtime
alerts/state API logic.
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _path in (
    ROOT / "warehouse",
    ROOT / "ml",
    ROOT / "generator",
    ROOT / "backend",
):
    sys.path.insert(0, str(_path))

from contract import (  # noqa: E402
    SUMMARY_SCHEMA,
    contract_document,
    normalize_summary,
    summary_contract_view,
    validate_summary_contract,
)
import score_batch as sb  # noqa: E402
import profile_dataset as profile_mod  # noqa: E402
from simulator import (  # noqa: E402
    aggregate_calibration,
    build_machine_profile,
    calibration_checks,
    calibration_stats,
    simulate_segment,
)


# ---------------------------------------------------------------------------
# V3 primary — warehouse contract & summary API
# ---------------------------------------------------------------------------

def _load_artifact(name: str):
    return json.loads((ROOT / "data" / "artifacts" / name).read_text(encoding="utf-8"))


def test_warehouse_contract_validates_committed_artifacts():
    summary = _load_artifact("warehouse_summary.json")
    queries = _load_artifact("queries_results.json")
    view = summary_contract_view(summary, queries)
    assert view["available"] is True
    assert view["schema"] == SUMMARY_SCHEMA
    assert view["validation"]["valid"] is True, view["validation"]["issues"]
    assert view["validation"]["issues"] == []
    assert view["validation"]["checks_total"] >= 15
    assert view["validation"]["checks_passed"] == view["validation"]["checks_total"]
    assert view["table_count"] == 2
    assert view["partition_count"] == view["totals"]["partitions"]
    assert view["query_count"] == len(queries["queries"])
    assert view["contract"]["partition_key"] == "dt"
    assert set(view["contract"]["required_tables"]) == {"clean_parquet", "machine_daily"}
    assert view["storage"]["formatted"]["clean_parquet_bytes"].endswith(("Ko", "Mo"))


def test_warehouse_contract_empty_invalid_and_derived_totals():
    empty = summary_contract_view(None, None)
    assert empty["available"] is False
    assert empty["totals"]["measures"] == 0
    assert empty["tables"] == []
    assert empty["validation"]["valid"] is False
    assert empty["validation"]["issues"]

    # Totals derivable from partitions but tables missing -> invalid contract.
    partial = summary_contract_view(
        {
            "generated_at": "2026-12-22 00:00:00",
            "partitions": [
                {"dt": "2026-12-23", "measures": 20},
                {"dt": "2026-12-22", "measures": 30},
            ],
        },
        None,
    )
    assert partial["totals"]["measures"] == 50
    assert partial["totals"]["days"] == 2
    assert partial["totals"]["partitions"] == 2
    assert [p["dt"] for p in partial["partitions"]] == ["2026-12-22", "2026-12-23"]
    assert partial["available"] is True
    assert partial["validation"]["valid"] is False
    issue_names = {i.split(":", 1)[0] for i in partial["validation"]["issues"]}
    assert "tables.required_present" in issue_names

    # Non-monotonic totals are reported even on a minimal object.
    bad = normalize_summary({"totals": {"measures": 10, "days": 0}})
    report = validate_summary_contract(bad)
    assert report["valid"] is False
    assert any(c["name"] == "totals.days_positive" and not c["ok"] for c in report["checks"])

    doc = contract_document()
    assert doc["schema"] == SUMMARY_SCHEMA
    assert doc["partition_key"] == "dt"
    assert doc["required_tables"] == ["clean_parquet", "machine_daily"]
    assert doc["table_columns"]["clean_parquet"][-1] == "dt"


def test_warehouse_summary_and_contract_api(tmp_path, monkeypatch):
    # Use committed valid artifacts copied into an isolated artifacts dir.
    for name in ("warehouse_summary.json", "queries_results.json"):
        (tmp_path / name).write_text(
            (ROOT / "data" / "artifacts" / name).read_text(encoding="utf-8"),
            encoding="utf-8",
        )
    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)

    res = client.get("/api/warehouse/summary")
    assert res.status_code == 200
    body = res.json()
    assert body["available"] is True
    assert body["validation"]["valid"] is True
    assert body["table_count"] == 2
    assert body["partition_count"] == 2
    assert body["storage"]["formatted"]["clean_csv_bytes"].endswith("Mo")

    res = client.get("/api/warehouse")
    assert res.status_code == 200
    assert res.json()["validation"]["valid"] is True

    res = client.get("/api/warehouse/contract")
    assert res.status_code == 200
    contract_doc = res.json()
    assert contract_doc["schema"] == SUMMARY_SCHEMA
    assert contract_doc["required_tables"] == ["clean_parquet", "machine_daily"]
    assert "machine_daily" in contract_doc["table_columns"]


# ---------------------------------------------------------------------------
# V1 peer — calibrated generator & dataset profile
# ---------------------------------------------------------------------------

def test_generator_calibration_helpers_on_simulated_machine():
    profile = build_machine_profile(
        index=0,
        start_epoch=1_700_000_000.0,
        days=2,
        interval_seconds=60,
        seed=7,
        failure_rate_per_day=1.0,
        ensure_failures=True,
    )
    import numpy as np
    import pandas as pd

    rng = np.random.default_rng(11)
    frames = [
        simulate_segment(profile, 1_700_000_000.0 + day * 86400.0, 1_700_000_000.0 + (day + 1) * 86400.0, 60, rng)
        for day in range(2)
    ]
    df = pd.concat(frames, ignore_index=True)
    stats = calibration_stats(df)
    assert stats["rows"] == len(df)
    assert stats["failure_rows"] > 0
    for sensor in ("temperature", "vibration", "pression"):
        assert stats["normal"][sensor]["count"] > 0
        assert stats["normal"][sensor]["min"] <= stats["normal"][sensor]["p50"] <= stats["normal"][sensor]["max"]
    combined = aggregate_calibration([calibration_stats(frame) for frame in frames])
    checks = calibration_checks(combined)
    assert checks["calibrated"] is True, checks["checks"]
    assert checks["failure_direction_checked"] is True
    by_name = {c["name"]: c for c in checks["checks"]}
    assert by_name["normal.temperature.mean"]["ok"] is True
    assert by_name["failure.temperature.delta"]["observed"] > 0
    assert by_name["failure.pression.delta"]["observed"] > 0

    # Without failure rows the direction checks are explicitly skipped, not failed.
    no_failure = calibration_stats(df.assign(panne=0))
    checks_none = calibration_checks(no_failure)
    assert checks_none["failure_direction_checked"] is False
    assert all(c.get("skipped") for c in checks_none["checks"] if c["name"].startswith("failure."))


def test_generator_cli_emits_calibration_block_and_digests(tmp_path):
    out = tmp_path / "raw"
    summary_path = tmp_path / "summary.json"
    proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "generator" / "generate.py"),
            "--machines", "3", "--days", "1", "--interval", "60",
            "--output", str(out), "--summary", str(summary_path),
            "--mode", "sample", "--ensure-failures", "--seed", "19",
            "--duplicate-rate", "0.01", "--missing-rate", "0.005",
        ],
        capture_output=True, text=True, check=False,
    )
    assert proc.returncode == 0, proc.stderr
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["calibration"]["calibrated"] is True
    assert summary["calibration"]["observed"]["failure_rows"] == summary["positive_panne_rows"]
    assert len(summary["calibration"]["checks"]) == 6
    assert len(summary["calibration"]["per_day"]) == 1
    file_meta = summary["files"]["raw_01.csv"]
    assert len(file_meta["sha256"]) == 64
    assert file_meta["failure_rows"] > 0


def test_profile_dataset_validation_and_cli(tmp_path):
    profile = _load_artifact("dataset1_profile.json")
    report = profile_mod.validate_profile(profile)
    assert report["valid"] is True, report["failed"]
    assert report["summary"]["rows"] == profile["rows"]
    assert "temperature" in report["summary"]["sensors"]

    broken = json.loads(json.dumps(profile))
    broken["calibration_for_project"] = {}
    broken_report = profile_mod.validate_profile(broken)
    assert broken_report["valid"] is False
    failed_names = {c["name"] for c in broken_report["failed"]}
    assert "calibration_for_project.present" in failed_names

    proc = subprocess.run(
        [sys.executable, str(ROOT / "generator" / "profile_dataset.py"), "--validate",
         str(ROOT / "data" / "artifacts" / "dataset1_profile.json")],
        capture_output=True, text=True, check=False,
    )
    assert proc.returncode == 0, proc.stderr
    cli_report = json.loads(proc.stdout)
    assert cli_report["valid"] is True

    broken_path = tmp_path / "broken_profile.json"
    broken_path.write_text(json.dumps(broken), encoding="utf-8")
    proc_bad = subprocess.run(
        [sys.executable, str(ROOT / "generator" / "profile_dataset.py"), "--validate", str(broken_path)],
        capture_output=True, text=True, check=False,
    )
    assert proc_bad.returncode == 3


# ---------------------------------------------------------------------------
# V2 peer — Spark batch scoring module
# ---------------------------------------------------------------------------

def test_score_batch_helpers_and_artifacts(tmp_path):
    assert sb.risk_level(0.95) == "élevé"
    assert sb.risk_level(0.7) == "élevé"
    assert sb.risk_level(0.5) == "moyen"
    assert sb.risk_level(0.4) == "moyen"
    assert sb.risk_level(0.1) == "faible"

    assert sb.probability_from_vector(None) == 0.0
    assert sb.probability_from_vector([0.1, 0.9]) == 0.9

    class _FakeSparkVector:
        def toArray(self):
            return [0.2, 0.8]

    assert sb.probability_from_vector(_FakeSparkVector()) == 0.8
    assert sb.probability_from_vector([1.0]) == 0.0

    manifest = _load_artifact("model_manifest.json")
    assert sb.validate_feature_contract(manifest) == []
    incomplete = dict(manifest)
    incomplete["feature_contract"] = {"features": ["f1"], "feature_count": 1}
    issues = sb.validate_feature_contract(incomplete)
    assert any("features" in issue for issue in issues)
    assert sb.validate_feature_contract(None)

    records = [
        sb.make_prediction_record("M002", "2026-12-23 10:00:00", "2026-12-23 10:30:00", 0.42, count=30, actual_label=0),
        sb.make_prediction_record("M001", "2026-12-23 10:00:00", "2026-12-23 10:30:00", 0.91, count=30, actual_label=1),
        sb.make_prediction_record("M003", "2026-12-23 10:00:00", "2026-12-23 10:30:00", 0.08, count=30, actual_label=0),
    ]
    assert records[1]["key"].startswith("M001#")
    summary, pred_path, summary_path = sb.write_batch_artifacts(records, tmp_path, threshold=0.5)
    stored = json.loads(pred_path.read_text(encoding="utf-8"))
    assert [r["machine_id"] for r in stored] == ["M001", "M002", "M003"]
    assert [r["risk_level"] for r in stored] == ["élevé", "moyen", "faible"]
    assert summary["total"] == 3
    assert summary["high_risk"] == 1
    assert summary["medium_risk"] == 1
    assert summary["low_risk"] == 1
    assert summary["predicted_positives"] == 1
    assert summary["actual_positives"] == 1
    assert summary["confusion_matrix"] == {"tp": 1, "fp": 0, "fn": 0, "tn": 2}
    assert summary["feature_contract"]["feature_count"] == 12
    assert summary["top_prediction"]["machine_id"] == "M001"
    loaded_summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert loaded_summary["schema"] == sb.BATCH_SCHEMA
    assert loaded_summary["artifacts"]["predictions"] == "batch_predictions.json"

    assert sb.summarize_batch_predictions([])["total"] == 0
    assert sb.summarize_batch_predictions([])["top_prediction"] is None


def test_score_batch_cli_help_does_not_require_pyspark():
    proc = subprocess.run(
        [sys.executable, str(ROOT / "ml" / "score_batch.py"), "--help"],
        capture_output=True, text=True, check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "--model-path" in proc.stdout
    assert "--threshold" in proc.stdout


# ---------------------------------------------------------------------------
# V4 peer — predictions API filtering/sorting/pagination
# ---------------------------------------------------------------------------

def _write_prediction_fixture(base: Path):
    predictions = [
        {"key": "M001#1", "machine_id": "M001", "window_start": "2026-12-23 09:00:00", "window_end": "2026-12-23 09:30:00", "probability": 0.91, "prediction": 1, "actual_label": 1, "risk_level": "élevé", "count": 30},
        {"key": "M001#2", "machine_id": "M001", "window_start": "2026-12-23 10:00:00", "window_end": "2026-12-23 10:30:00", "probability": 0.42, "prediction": 0, "actual_label": 0, "risk_level": "moyen", "count": 24},
        {"key": "M002#1", "machine_id": "M002", "window_start": "2026-12-23 08:00:00", "window_end": "2026-12-23 08:30:00", "probability": 0.75, "prediction": 1, "actual_label": 0, "risk_level": "élevé", "count": 18},
        {"key": "M002#2", "machine_id": "M002", "window_start": "2026-12-23 11:00:00", "window_end": "2026-12-23 11:30:00", "probability": 0.11, "prediction": 0, "actual_label": 0, "risk_level": "faible", "count": 12},
        {"key": "M003#1", "machine_id": "M003", "window_start": "2026-12-23 12:00:00", "window_end": "2026-12-23 12:30:00", "probability": 0.65, "prediction": 1, "actual_label": 1, "risk_level": "moyen", "count": 30},
    ]
    (base / "predictions.json").write_text(json.dumps(predictions), encoding="utf-8")
    (base / "model_metrics.json").write_text(json.dumps({"metrics": {"accuracy": 0.9}, "dataset": {"features": []}}), encoding="utf-8")


def test_predictions_api_filters_sort_and_pagination(tmp_path, monkeypatch):
    _write_prediction_fixture(tmp_path)
    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)

    res = client.get("/api/predictions")
    assert res.status_code == 200
    body = res.json()
    assert body["total"] == 5
    assert body["returned"] == 5
    assert body["sort"] == "probability" and body["order"] == "desc"
    assert [p["probability"] for p in body["predictions"]] == [0.91, 0.75, 0.65, 0.42, 0.11]
    assert body["summary"]["total"] == 5
    assert body["filtered_summary"]["total"] == 5

    res = client.get("/api/predictions?machine_id=M001")
    assert res.status_code == 200
    assert res.json()["total"] == 2
    assert {p["machine_id"] for p in res.json()["predictions"]} == {"M001"}

    res = client.get("/api/predictions?risk_level=élevé")
    assert res.json()["total"] == 2
    assert all(p["risk_level"] == "élevé" for p in res.json()["predictions"])

    res = client.get("/api/predictions?min_probability=0.5&max_probability=0.8")
    assert res.json()["total"] == 2
    assert [p["probability"] for p in res.json()["predictions"]] == [0.75, 0.65]

    res = client.get("/api/predictions?actual_label=0&prediction=0")
    assert res.json()["total"] == 2

    # Sorting ascending by window_end and by machine_id
    res = client.get("/api/predictions?sort=window_end&order=asc")
    assert res.status_code == 200
    assert [p["window_end"] for p in res.json()["predictions"]] == sorted(
        p["window_end"] for p in res.json()["predictions"]
    )

    res = client.get("/api/predictions?sort=count&order=desc&limit=2")
    assert res.status_code == 200
    assert [p["count"] for p in res.json()["predictions"]] == [30, 30]
    assert res.json()["returned"] == 2

    # Pagination
    res = client.get("/api/predictions?offset=1&limit=2")
    assert res.status_code == 200
    assert res.json()["total"] == 5
    assert res.json()["returned"] == 2
    assert res.json()["offset"] == 1
    assert [p["probability"] for p in res.json()["predictions"]] == [0.75, 0.65]
    assert res.json()["filtered_summary"]["total"] == 5

    # Window bounds (date-only end bound covers the whole day)
    res = client.get("/api/predictions?window_from=2026-12-23 10:00:00&window_to=2026-12-23")
    assert res.status_code == 200
    assert res.json()["total"] == 3
    assert all(p["window_end"] >= "2026-12-23 10:00:00" for p in res.json()["predictions"])

    # Validation errors
    assert client.get("/api/predictions?min_probability=0.8&max_probability=0.2").status_code == 422
    assert client.get("/api/predictions?sort=unknown").status_code == 422
    assert client.get("/api/predictions?order=sideways").status_code == 422
    assert client.get("/api/predictions?risk_level=inconnu").status_code == 422
    assert client.get("/api/predictions?window_from=not-a-date").status_code == 422
    assert client.get("/api/predictions?window_from=2026-12-24&window_to=2026-12-23").status_code == 422
    assert client.get("/api/predictions?actual_label=2").status_code == 422
    assert client.get("/api/predictions?offset=-1").status_code == 422


# ---------------------------------------------------------------------------
# V5 peer — alerts, state and realtime APIs
# ---------------------------------------------------------------------------

def _write_realtime_fixture(base: Path):
    alerts = [
        {"key": "M001#a", "machine_id": "M001", "severity": "critique", "window_start": "2026-12-22 10:00:00", "window_end": "2026-12-22 10:05:00", "message": "Température moyenne 95.0 °C > 85 °C", "alert_type": "Température", "count": 30, "avg_temperature": 95.0, "avg_vibration": 8.1, "avg_pression": 2.5, "max_panne": 1},
        {"key": "M002#b", "machine_id": "M002", "severity": "avertissement", "window_start": "2026-12-22 09:58:00", "window_end": "2026-12-22 10:03:00", "message": "Vibration 7.5 mm/s > 7 mm/s", "alert_type": "Vibration", "count": 20, "avg_temperature": 63.0, "avg_vibration": 7.5, "avg_pression": 4.8, "max_panne": 0},
        {"key": "M001#c", "machine_id": "M001", "severity": "avertissement", "window_start": "2026-12-22 10:10:00", "window_end": "2026-12-22 10:15:00", "message": "Pression moyenne 3.0 bar < 3,2 bar", "alert_type": "Pression", "count": 5, "avg_temperature": 62.0, "avg_vibration": 2.1, "avg_pression": 3.0, "max_panne": 0},
    ]
    (base / "alerts.json").write_text(json.dumps(alerts), encoding="utf-8")
    states = {
        "M001": {"machine_id": "M001", "event_time": "2026-12-22 10:05:00", "temperature": 96.0, "vibration": 8.4, "pression": 2.6, "panne": 1},
        "M002": {"machine_id": "M002", "event_time": "2026-12-22 10:06:00", "temperature": 64.0, "vibration": 7.6, "pression": 4.8, "panne": 0},
        "M003": {"machine_id": "M003", "event_time": "2026-12-22 10:06:00", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
        "M004": {"machine_id": "M004", "event_time": "2026-12-22 10:06:00", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
    }
    (base / "live_state.json").write_text(json.dumps(states), encoding="utf-8")
    predictions = [
        {"machine_id": "M001", "window_start": "2026-12-22 09:35:00", "window_end": "2026-12-22 10:05:00", "probability": 0.91, "prediction": 1, "risk_level": "élevé", "count": 180},
        {"machine_id": "M003", "window_start": "2026-12-22 09:36:00", "window_end": "2026-12-22 10:06:00", "probability": 0.42, "prediction": 0, "risk_level": "moyen", "count": 180},
    ]
    (base / "stream_predictions.json").write_text(json.dumps(predictions), encoding="utf-8")


def test_alerts_state_realtime_filters_and_summary(tmp_path, monkeypatch):
    _write_realtime_fixture(tmp_path)
    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)

    res = client.get("/api/alerts")
    assert res.status_code == 200
    body = res.json()
    assert body["total"] == 3
    assert body["total_unfiltered"] == 3
    assert body["returned"] == 3
    assert body["alerts"][0]["window_end"] == "2026-12-22 10:15:00"
    assert body["summary"]["by_severity"] == {"critique": 1, "avertissement": 2}
    assert body["summary"]["latest_alert"]["machine_id"] == "M001"

    res = client.get("/api/alerts?severity=avertissement")
    assert res.json()["total"] == 2
    assert all(a["severity"] == "avertissement" for a in res.json()["alerts"])
    assert res.json()["filtered_summary"]["total_alerts"] == 2

    res = client.get("/api/alerts?machine_id=M001")
    assert res.json()["total"] == 2

    res = client.get("/api/alerts?search=vibration")
    assert res.json()["total"] == 1
    assert res.json()["alerts"][0]["machine_id"] == "M002"

    res = client.get("/api/alerts?alert_type=pression")
    assert res.json()["total"] == 1
    assert res.json()["alerts"][0]["window_end"] == "2026-12-22 10:15:00"

    res = client.get("/api/alerts?min_count=20")
    assert res.json()["total"] == 2

    res = client.get("/api/alerts?window_from=2026-12-22 10:04:00&window_to=2026-12-22 10:05:00")
    assert res.json()["total"] == 1
    assert res.json()["alerts"][0]["key"] == "M001#a"

    res = client.get("/api/alerts?sort=severity&order=asc")
    assert res.status_code == 200
    assert res.json()["alerts"][0]["severity"] == "critique"

    res = client.get("/api/alerts?offset=1&limit=1&sort=window_end&order=desc")
    assert res.json()["total"] == 3
    assert res.json()["returned"] == 1
    assert res.json()["alerts"][0]["window_end"] == "2026-12-22 10:05:00"

    # /api/alerts/summary optional filters
    res = client.get("/api/alerts/summary")
    assert res.status_code == 200
    summary = res.json()
    assert summary["total_alerts"] == 3
    assert summary["critical_alerts"] == 1
    assert summary["status_counts"] == {"panne": 1, "alerte": 1, "surveillance": 1, "normal": 1}
    assert summary["prediction_risk_counts"] == {"élevé": 1, "moyen": 1, "faible": 0}
    assert summary["machines_alerted"] == 2
    assert summary["by_severity"] == {"critique": 1, "avertissement": 2}

    res = client.get("/api/alerts/summary?severity=critique")
    assert res.status_code == 200
    assert res.json()["total_alerts"] == 1
    assert res.json()["total_unfiltered_alerts"] == 3
    assert res.json()["filters"] == {"machine_id": "", "severity": "critique"}

    # /api/state filters
    res = client.get("/api/state")
    assert res.status_code == 200
    state_body = res.json()
    assert state_body["count"] == 4
    assert state_body["status_counts"] == {"panne": 1, "alerte": 1, "surveillance": 1, "normal": 1}

    res = client.get("/api/state?status=alerte")
    assert res.status_code == 200
    assert res.json()["count"] == 1
    assert res.json()["machines"][0]["machine_id"] == "M002"

    res = client.get("/api/state?machine_id=M001")
    assert res.json()["failed"] == ["M001"]
    assert res.json()["machines"][0]["status"] == "panne"

    res = client.get("/api/state?search=température")
    assert res.status_code == 200
    assert res.json()["count"] == 1
    assert res.json()["machines"][0]["machine_id"] == "M001"

    res = client.get("/api/state?offset=1&limit=2")
    assert res.json()["count"] == 4
    assert res.json()["returned"] == 2
    assert res.json()["offset"] == 1

    # /api/realtime machine filter and limits
    res = client.get("/api/realtime?machine_id=M001")
    assert res.status_code == 200
    rt = res.json()
    assert rt["alerts_total"] == 2
    assert rt["states_total"] == 1
    assert rt["predictions_total"] == 1
    assert [s["machine_id"] for s in rt["states"]] == ["M001"]
    assert rt["status_counts"]["panne"] == 1

    res = client.get("/api/realtime?limit=1")
    assert res.status_code == 200
    rt = res.json()
    assert len(rt["alerts"]) == 1
    assert len(rt["predictions"]) == 1
    assert rt["alerts_total"] == 3
    assert rt["predictions_total"] == 2
    assert len(rt["states"]) == 4
    assert rt["thresholds"]["temperature_avg_c"] == 85.0

    # Validation errors on filters
    assert client.get("/api/alerts?severity=inconnue").status_code == 422
    assert client.get("/api/alerts?sort=unknown").status_code == 422
    assert client.get("/api/alerts?order=up").status_code == 422
    assert client.get("/api/alerts?window_from=bad").status_code == 422
    assert client.get("/api/alerts/summary?severity=inconnue").status_code == 422
    assert client.get("/api/state?status=inconnu").status_code == 422
