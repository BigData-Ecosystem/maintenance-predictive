"""Tests for Alae's V2 Batch/MapReduce slice and its peer slices.

Covers mapper/reducer, local pipeline, Pig conformance, batch/machines API,
warehouse query runner/API, ML model manifest, streaming pure transforms and
late-event/watermark semantics.
"""
from __future__ import annotations

import json
import math
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "mapreduce"))
sys.path.insert(0, str(ROOT / "warehouse"))
sys.path.insert(0, str(ROOT / "ml"))
sys.path.insert(0, str(ROOT / "streaming"))
sys.path.insert(0, str(ROOT / "backend"))

import local_pipeline as lp  # noqa: E402
from common import filter_query_document, parse_sql_queries, run_named_queries  # noqa: E402
from model_manifest import build_model_manifest, sha256_file, write_model_manifest  # noqa: E402
from streaming import transforms as st  # noqa: E402


# ---------------------------------------------------------------------------
# MapReduce mapper / reducer
# ---------------------------------------------------------------------------

def test_mapper_validates_ranges_and_emits_machine_date_keys():
    lines = "\n".join([
        "machine_id,event_time,temperature,vibration,pression,panne",
        "M001,2026-12-22 10:00:00,60.0,2.0,5.0,0",
        "M002,2026-12-22 10:00:10,95.5,8.2,2.4,1",
        "M001,2026-12-22 10:00:20,500.0,2.0,5.0,0",
        "M001,2026-12-22 10:00:30,60.0,-1.0,5.0,0",
        "M001,2026-12-22 10:00:40,60.0,2.0,25.0,0",
        "M1-bad,2026-12-22 10:00:50,60.0,2.0,5.0,0",
        "M001,2026-12-22 10:01:00,60.0,2.0,5.0,2",
        "M001,bad-time,60.0,2.0,5.0,0",
        "M001,2026-12-22 10:01:10,60.0",
        "",
    ]) + "\n"
    proc = subprocess.run(
        [sys.executable, str(ROOT / "mapreduce" / "mapper.py")],
        input=lines, text=True, capture_output=True, check=True,
    )
    out = [line for line in proc.stdout.splitlines() if line.strip()]
    assert len(out) == 2
    key, values = out[0].split("\t")
    assert key == "M001,2026-12-22"
    assert values == "60.0000,2.0000,5.0000,0"
    key2, values2 = out[1].split("\t")
    assert key2 == "M002,2026-12-22"
    assert values2 == "95.5000,8.2000,2.4000,1"


def test_reducer_aggregates_min_max_mean_and_failure_rate():
    lines = "\n".join([
        "M001,2026-12-22\t58.0,1.8,5.2,0",
        "M001,2026-12-22\t62.0,2.2,4.8,0",
        "M001,2026-12-22\t92.0,8.0,2.5,1",
        "M002,2026-12-22\t61.0,2.0,5.0,0",
        "M002,2026-12-22\t63.0,2.4,4.6,0",
    ]) + "\n"
    proc = subprocess.run(
        [sys.executable, str(ROOT / "mapreduce" / "reducer.py")],
        input=lines, text=True, capture_output=True, check=True,
    )
    rows = [line.split(",") for line in proc.stdout.splitlines() if line.strip()]
    assert len(rows) == 2
    m1 = dict(zip(lp.STATS_COLUMNS, rows[0]))
    assert m1["machine_id"] == "M001" and m1["date"] == "2026-12-22"
    assert m1["rows"] == "3"
    assert m1["temp_min"] == "58.000" and m1["temp_max"] == "92.000"
    assert abs(float(m1["temp_mean"]) - (58 + 62 + 92) / 3) < 1e-3
    assert m1["panne_count"] == "1"
    assert abs(float(m1["panne_rate"]) - 1 / 3) < 1e-4
    m2 = dict(zip(lp.STATS_COLUMNS, rows[1]))
    assert m2["machine_id"] == "M002"
    assert m2["panne_count"] == "0" and m2["rows"] == "2"


def test_mapper_and_reducer_stay_python35_compatible():
    import ast
    for name in ("mapper.py", "reducer.py"):
        source = (ROOT / "mapreduce" / name).read_text(encoding="utf-8")
        # Reject f-strings / modern syntax unsupported by the Python 3.5 image.
        ast.parse(source, filename=name, feature_version=(3, 5))


# ---------------------------------------------------------------------------
# Local pipeline + Pig conformance
# ---------------------------------------------------------------------------

def test_local_clean_matches_pig_rules_and_regex_contract():
    df = pd.DataFrame([
        {"machine_id": "M001", "event_time": "2026-12-22 00:00:00", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
        {"machine_id": "M001", "event_time": "2026-12-22 00:00:00", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
        {"machine_id": "machine_id", "event_time": "event_time", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
        {"machine_id": "X999", "event_time": "2026-12-22 00:01:00", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
        {"machine_id": "M2", "event_time": "not-a-timestamp", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
        {"machine_id": "M002", "event_time": "2026-12-22 00:01:00", "temperature": None, "vibration": 2.0, "pression": 5.0, "panne": 0},
        {"machine_id": "M002", "event_time": "2026-12-22 00:02:00", "temperature": 201.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
        {"machine_id": "M002", "event_time": "2026-12-22 00:03:00", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 3},
        {"machine_id": "M2", "event_time": "2026-12-22 00:04:00", "temperature": 61.0, "vibration": 2.5, "pression": 4.8, "panne": 1},
    ])
    cleaned, summary = lp.clean(df)
    assert list(cleaned.columns) == lp.SCHEMA
    assert cleaned["machine_id"].tolist() == ["M001", "M2"]
    assert summary["raw_rows"] == 9
    assert summary["valid_rows"] == 3
    assert summary["clean_rows"] == 2
    assert summary["duplicates_removed"] == 1
    assert summary["invalid_rows_removed"] == 6

    pig = (ROOT / "pig" / "clean.pig").read_text(encoding="utf-8")
    for needle in (
        "REGEX_EXTRACT(machine_id, '^M[0-9]+$', 0) IS NOT NULL",
        "REGEX_EXTRACT(event_time, '^[0-9]{4}-[0-9]{2}-[0-9]{2}",
        "temperature >= -20.0 AND temperature <= 200.0",
        "vibration >= 0.0 AND vibration <= 100.0",
        "pression >= 0.0 AND pression <= 20.0",
        "(panne == 0 OR panne == 1)",
        "dedup = DISTINCT valid",
        "STORE dedup INTO '$clean'",
        "STORE raw_count INTO '$counts/raw'",
    ):
        assert needle in pig, needle


def test_pig_wrappers_use_jobs_profile_and_non_login_bash():
    for rel in ("deploy/scripts/run_pig.sh", "deploy/scripts/export_clean.sh"):
        script = (ROOT / rel).read_text(encoding="utf-8")
        assert "--profile jobs" in script
        assert "bash -lc" not in script
        assert "bash -c" in script
        subprocess.run(["bash", "-n", str(ROOT / rel)], check=True)


def test_local_pipeline_end_to_end_artifacts(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    pd.DataFrame([
        {"machine_id": "M001", "event_time": "2026-12-22 00:00:00", "temperature": 58.0, "vibration": 1.8, "pression": 5.2, "panne": 0},
        {"machine_id": "M001", "event_time": "2026-12-22 00:00:10", "temperature": 62.0, "vibration": 2.2, "pression": 4.8, "panne": 0},
        {"machine_id": "M001", "event_time": "2026-12-22 00:00:20", "temperature": 92.0, "vibration": 8.0, "pression": 2.5, "panne": 1},
        {"machine_id": "M001", "event_time": "2026-12-23 00:00:10", "temperature": 60.0, "vibration": 2.0, "pression": 5.0, "panne": 0},
    ]).to_csv(raw / "raw_01.csv", index=False)
    artifacts = tmp_path / "artifacts"
    proc = subprocess.run(
        [
            sys.executable, str(ROOT / "mapreduce" / "local_pipeline.py"),
            "--input", str(raw), "--artifacts", str(artifacts),
            "--clean-out", str(tmp_path / "clean.csv"),
            "--stats-out", str(tmp_path / "stats.csv"),
        ],
        text=True, capture_output=True, check=False,
    )
    assert proc.returncode == 0, proc.stderr
    batch = json.loads((artifacts / "batch_summary.json").read_text(encoding="utf-8"))
    cleaning = json.loads((artifacts / "cleaning_summary.json").read_text(encoding="utf-8"))
    assert cleaning["clean_rows"] == 4
    assert batch["total_machine_days"] == 2
    assert batch["machines"] == 1 and batch["days"] == 2
    assert batch["panne_count"] == 1
    assert batch["worst_machine"]["machine_id"] == "M001"
    assert len(json.loads((artifacts / "daily_stats.json").read_text(encoding="utf-8"))) == 2
    assert (tmp_path / "clean.csv").exists() and (tmp_path / "stats.csv").exists()


# ---------------------------------------------------------------------------
# Batch/machines API
# ---------------------------------------------------------------------------

def _write_batch_artifacts(base: Path):
    daily = [
        {"machine_id": "M001", "date": "2026-12-22", "rows": 100, "temp_min": 50.0, "temp_max": 99.0, "temp_mean": 70.0, "vib_min": 1.0, "vib_max": 9.0, "vib_mean": 3.0, "pressure_min": 2.0, "pressure_max": 6.0, "pressure_mean": 4.5, "panne_count": 5, "panne_rate": 0.05},
        {"machine_id": "M001", "date": "2026-12-23", "rows": 100, "temp_min": 52.0, "temp_max": 80.0, "temp_mean": 61.0, "vib_min": 1.0, "vib_max": 4.0, "vib_mean": 2.0, "pressure_min": 4.0, "pressure_max": 6.0, "pressure_mean": 5.0, "panne_count": 0, "panne_rate": 0.0},
        {"machine_id": "M002", "date": "2026-12-22", "rows": 50, "temp_min": 55.0, "temp_max": 70.0, "temp_mean": 60.0, "vib_min": 1.0, "vib_max": 2.0, "vib_mean": 1.5, "pressure_min": 4.5, "pressure_max": 5.5, "pressure_mean": 5.0, "panne_count": 0, "panne_rate": 0.0},
    ]
    (base / "daily_stats.json").write_text(json.dumps(daily), encoding="utf-8")
    (base / "cleaning_summary.json").write_text(json.dumps({"raw_rows": 260, "valid_rows": 250, "clean_rows": 250}), encoding="utf-8")
    (base / "batch_summary.json").write_text(json.dumps({
        "cleaning": {"clean_rows": 250}, "total_machine_days": 3, "machines": 2, "days": 2,
        "panne_count": 5, "rows": 250, "worst_machine": {"machine_id": "M001"},
    }), encoding="utf-8")


def test_machines_and_batch_api_endpoints(tmp_path, monkeypatch):
    _write_batch_artifacts(tmp_path)
    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)
    res = client.get("/api/machines")
    assert res.status_code == 200
    body = res.json()
    assert body["total"] == 2
    assert body["summary"]["machines"] == 2
    assert body["machines"][0]["machine_id"] == "M001"
    assert body["machines"][0]["status"] in {"normal", "surveillance", "critique"}

    res = client.get("/api/machines?search=M002&sort=machine")
    assert res.status_code == 200
    assert [m["machine_id"] for m in res.json()["machines"]] == ["M002"]

    res = client.get("/api/machines/M001")
    assert res.status_code == 200
    detail = res.json()
    assert len(detail["daily"]) == 2
    assert detail["machine"]["rows_total"] == 200
    assert client.get("/api/machines/M999").status_code == 404

    res = client.get("/api/batch/summary")
    assert res.status_code == 200
    assert res.json()["available"] is True
    assert res.json()["panne_count"] == 5

    res = client.get("/api/batch/daily?machine_id=M001&sort=date&limit=1")
    assert res.status_code == 200
    d = res.json()
    assert d["total"] == 2 and d["returned"] == 1
    assert d["rows"][0]["date"] == "2026-12-22"

    res = client.get("/api/batch/daily?date=2026-12-23&sort=panne")
    assert res.status_code == 200
    assert res.json()["total"] == 1

    res = client.get("/api/batch/cleaning")
    assert res.status_code == 200
    assert res.json()["cleaning"]["clean_rows"] == 250


def test_batch_summary_falls_back_to_daily_stats(tmp_path, monkeypatch):
    (tmp_path / "daily_stats.json").write_text(json.dumps([
        {"machine_id": "M001", "date": "2026-12-22", "rows": 10, "temp_min": 50.0, "temp_max": 90.0, "temp_mean": 70.0, "vib_min": 1.0, "vib_max": 8.0, "vib_mean": 3.0, "pressure_min": 2.5, "pressure_max": 6.0, "pressure_mean": 4.5, "panne_count": 2, "panne_rate": 0.2},
        {"machine_id": "M002", "date": "2026-12-22", "rows": 30, "temp_min": 55.0, "temp_max": 70.0, "temp_mean": 60.0, "vib_min": 1.0, "vib_max": 2.0, "vib_mean": 1.5, "pressure_min": 4.5, "pressure_max": 5.5, "pressure_mean": 5.0, "panne_count": 0, "panne_rate": 0.0},
    ]), encoding="utf-8")
    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)
    res = client.get("/api/batch/summary")
    assert res.status_code == 200
    body = res.json()
    assert body["available"] is True
    assert body["source"] == "calculé depuis daily_stats"
    assert body["machines"] == 2 and body["days"] == 1
    assert body["total_machine_days"] == 2
    assert body["panne_count"] == 2 and body["rows"] == 40
    assert body["worst_machine"]["machine_id"] == "M001"
    assert abs(body["daily"][0]["temp_mean"] - ((70 * 10 + 60 * 30) / 40)) < 1e-3


# ---------------------------------------------------------------------------
# Warehouse query runner + queries API
# ---------------------------------------------------------------------------

class FakeRow(dict):
    pass


class FakeDF:
    def __init__(self, columns, rows):
        self.columns = columns
        self._rows = rows

    def collect(self):
        return [FakeRow(r) for r in self._rows]


class FakeSpark:
    def __init__(self, mapping):
        self.mapping = mapping
        self.queries: list[str] = []

    def sql(self, sql):
        self.queries.append(sql)
        return self.mapping[sql]


def test_run_named_queries_caps_rows_serializes_and_times():
    queries = parse_sql_queries((ROOT / "warehouse" / "queries.sql").read_text(encoding="utf-8"))
    import datetime as dt
    spark = FakeSpark({
        queries[0]["sql"]: FakeDF(
            ["dt", "measures", "mean"],
            [{"dt": dt.date(2026, 12, 22), "measures": 100, "mean": 1.23456}, {"dt": dt.date(2026, 12, 23), "measures": 50, "mean": 2.0}],
        ),
        queries[1]["sql"]: FakeDF(["x"], [{"x": 1}]),
        queries[2]["sql"]: FakeDF(["x"], []),
        queries[3]["sql"]: FakeDF(["x"], []),
        queries[4]["sql"]: FakeDF(["x"], []),
        queries[5]["sql"]: FakeDF(["x"], []),
    })
    results = run_named_queries(spark, queries[:2], max_rows=1)
    assert [r["name"] for r in results] == ["daily_overview", "threshold_exceedance"]
    first = results[0]
    assert first["columns"] == ["dt", "measures", "mean"]
    assert first["row_count"] == 2
    assert first["returned_rows"] == 1
    assert first["rows"] == [["2026-12-22 00:00:00", 100, 1.2346]]
    assert first["sql"] == queries[0]["sql"]
    assert first["elapsed_ms"] >= 0
    assert len(spark.queries) == 2


def test_filter_query_document_by_name_search_and_limit():
    doc = {
        "generated_at": "2026-12-23 10:00:00",
        "source_rows": 100,
        "queries": [
            {"name": "daily_overview", "title": "Vue quotidienne", "description": "Par jour", "sql": "SELECT dt FROM clean_parquet"},
            {"name": "threshold_exceedance", "title": "Dépassements", "description": "Pression < 3.2", "sql": "SELECT * FROM clean_parquet"},
        ],
    }
    assert filter_query_document(None)["available"] is False
    all_doc = filter_query_document(doc)
    assert all_doc["total"] == 2 and all_doc["returned"] == 2
    assert all_doc["names"] == ["daily_overview", "threshold_exceedance"]
    one = filter_query_document(doc, name="threshold_exceedance")
    assert one["total"] == 1 and one["queries"][0]["name"] == "threshold_exceedance"
    found = filter_query_document(doc, search="pression")
    assert found["total"] == 1 and found["names"] == ["threshold_exceedance"]
    limited = filter_query_document(doc, limit=1)
    assert limited["total"] == 2 and limited["returned"] == 1
    assert filter_query_document(doc, search="introuvable")["total"] == 0


def test_warehouse_queries_api_search_limit_and_detail(tmp_path, monkeypatch):
    doc = {
        "generated_at": "2026-12-23 10:00:00",
        "source_rows": 100,
        "queries": [
            {"name": "daily_overview", "title": "Vue quotidienne", "description": "Par jour", "columns": ["dt"], "rows": [["2026-12-22"]], "row_count": 1, "sql": "SELECT dt FROM clean_parquet"},
            {"name": "threshold_exceedance", "title": "Dépassements", "description": "Pression", "columns": ["dt"], "rows": [["2026-12-22"]], "row_count": 1, "sql": "SELECT dt FROM clean_parquet WHERE pression < 3.2"},
        ],
    }
    (tmp_path / "queries_results.json").write_text(json.dumps(doc), encoding="utf-8")
    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)
    res = client.get("/api/warehouse/queries")
    assert res.status_code == 200
    body = res.json()
    assert body["total"] == 2 and body["returned"] == 2
    assert body["all_names"] == ["daily_overview", "threshold_exceedance"]

    res = client.get("/api/warehouse/queries?search=pression")
    assert res.status_code == 200
    assert res.json()["total"] == 1

    res = client.get("/api/warehouse/queries?limit=1")
    assert res.status_code == 200
    assert res.json()["total"] == 2 and res.json()["returned"] == 1

    res = client.get("/api/warehouse/queries/threshold_exceedance")
    assert res.status_code == 200
    assert res.json()["query"]["name"] == "threshold_exceedance"
    assert client.get("/api/warehouse/queries/unknown").status_code == 404

    (tmp_path / "queries_results.json").unlink()
    res = client.get("/api/warehouse/queries")
    assert res.status_code == 200
    assert res.json()["available"] is False
    assert client.get("/api/warehouse/queries/daily_overview").status_code == 404


# ---------------------------------------------------------------------------
# MLlib training helper / model manifest
# ---------------------------------------------------------------------------

def test_model_manifest_builder_and_committed_artifact(tmp_path):
    artifacts = ROOT / "data" / "artifacts"
    metrics = json.loads((artifacts / "model_metrics.json").read_text(encoding="utf-8"))
    manifest = build_model_manifest(metrics, "models/random_forest", artifacts_dir=artifacts)
    assert manifest["schema"].startswith("maintenance-predictive.model-manifest/")
    assert manifest["model"]["type"] == "RandomForestClassifier (Spark MLlib)"
    assert manifest["feature_contract"]["feature_count"] == 12
    assert manifest["feature_contract"]["features"] == metrics["dataset"]["features"]
    assert manifest["label"]["horizon_minutes"] == 30
    assert manifest["training"]["train_rows"] == metrics["dataset"]["train_rows"]
    assert manifest["evaluation"]["metrics"]["auc_roc"] == metrics["metrics"]["auc_roc"]
    assert manifest["artifacts"]["metrics"]["sha256"] == sha256_file(artifacts / "model_metrics.json")
    assert manifest["artifacts"]["predictions"]["sha256"] == sha256_file(artifacts / "predictions.json")
    assert manifest["deployment"]["default_threshold"] == 0.5

    committed = json.loads((artifacts / "model_manifest.json").read_text(encoding="utf-8"))
    assert committed["feature_contract"] == manifest["feature_contract"]
    assert committed["artifacts"]["metrics"]["sha256"] == manifest["artifacts"]["metrics"]["sha256"]
    assert committed["evaluation"]["metrics"]["auc_roc"] == metrics["metrics"]["auc_roc"]

    model_dir = tmp_path / "model"
    model_dir.mkdir()
    (model_dir / "metadata").write_text("spark", encoding="utf-8")
    out_art = tmp_path / "artifacts"
    out_art.mkdir()
    (out_art / "model_metrics.json").write_text(json.dumps(metrics), encoding="utf-8")
    written, out_path = write_model_manifest(metrics, model_dir, out_art)
    assert out_path.exists()
    assert written["model"]["persisted"] is True
    assert written["model"]["kind"] == "directory"
    assert written["model"]["files"] == ["metadata"]
    assert written["artifacts"]["metrics"]["sha256"] == sha256_file(out_art / "model_metrics.json")

    spark_ml = (ROOT / "ml" / "spark_ml.py").read_text(encoding="utf-8")
    assert "write_model_manifest(metrics, args.model_path, artifacts_dir)" in spark_ml


# ---------------------------------------------------------------------------
# Streaming pure transforms (V5 peer slice)
# ---------------------------------------------------------------------------

def _row(mid, ts, temp=60.0, vib=2.0, press=5.0, panne=0):
    return {"machine_id": mid, "event_time": ts, "temperature": temp, "vibration": vib, "pression": press, "panne": panne}


def test_transforms_parse_row_and_csv_validation():
    ok = st.parse_row(_row("M001", "2026-12-23 10:00:00"))
    assert ok["machine_id"] == "M001"
    assert ok["panne"] == 0
    assert ok["event_ms"] > 0 and ok["dt"] == "2026-12-23"
    csv_row = "M002,2026-12-23 10:00:10,61.5,2.5,4.8,1"
    parsed = st.parse_row(csv_row)
    assert parsed["temperature"] == 61.5 and parsed["panne"] == 1
    assert st.parse_row("M002,2026-12-23 10:00:10,61.5,2.5,4.8") is None
    assert st.parse_row(_row("BAD", "2026-12-23 10:00:00")) is None
    assert st.parse_row(_row("M001", "bad")) is None
    assert st.parse_row(_row("M001", "2026-12-23 10:00:00", temp=500)) is None
    assert st.parse_row(_row("M001", "2026-12-23 10:00:00", vib=float("nan"))) is None
    assert st.parse_row(_row("M001", "2026-12-23 10:00:00", press=25)) is None
    assert st.parse_row(_row("M001", "2026-12-23 10:00:00", panne=2)) is None
    assert st.parse_row(_row("M001", "2026-12-23 10:00:00", temp="")) is None
    valid, invalid = st.parse_rows([_row("M001", "2026-12-23 10:00:00"), "bad,line"])
    assert len(valid) == 1 and invalid == 1


def test_transforms_watermark_dedup_and_late_events():
    tf = st.StreamTransforms(watermark_minutes=10)
    first = tf.ingest([
        _row("M001", "2026-12-23 10:20:00"),
        _row("M001", "2026-12-23 10:20:00"),  # duplicate in batch
        _row("M002", "2026-12-23 10:10:00"),  # exactly at watermark -> accepted
        _row("bad", "2026-12-23 10:20:00"),
    ])
    assert [r["machine_id"] for r in first] == ["M001", "M002"]
    assert tf.stats["dropped_duplicates"] == 1
    assert tf.stats["dropped_invalid"] == 1
    assert tf.watermark == st.parse_event_ms("2026-12-23 10:10:00")

    second = tf.ingest([
        _row("M003", "2026-12-23 10:05:00"),  # older than watermark -> late
        _row("M001", "2026-12-23 10:11:00"),  # in-order new row
        _row("M002", "2026-12-23 10:10:00"),  # already seen key -> duplicate
    ])
    assert [r["machine_id"] for r in second] == ["M001"]
    assert tf.stats["dropped_late"] == 1
    assert tf.stats["dropped_duplicates"] == 2

    # Watermark advances with newer event times and drops previously unseen late rows.
    third = tf.ingest([
        _row("M001", "2026-12-23 10:40:00"),
        _row("M004", "2026-12-23 10:20:00"),  # < 10:30 watermark
        _row("M005", "2026-12-23 10:31:00"),  # >= watermark
    ])
    assert sorted(r["machine_id"] for r in third) == ["M001", "M005"]
    assert tf.stats["dropped_late"] == 2
    assert tf.max_event_ms == st.parse_event_ms("2026-12-23 10:40:00")

    missing_field = tf.ingest([{"machine_id": "M001"}])
    assert missing_field == []
    assert tf.stats["dropped_invalid"] == 2


def test_transforms_alert_windows_thresholds_and_severity():
    rows, invalid = st.parse_rows([
        _row("M001", "2026-12-23 10:00:00", temp=70.0, vib=2.0, press=5.0),
        _row("M001", "2026-12-23 10:00:30", temp=90.0, vib=8.0, press=2.5),
        _row("M002", "2026-12-23 10:00:00", temp=60.0, vib=2.0, press=5.0),
    ])
    assert invalid == 0
    all_windows = st.alert_windows(rows, only_triggered=False)
    # 5-min windows with 1-min slide: each event belongs to 5 windows
    m1_windows = [w for w in all_windows if w["machine_id"] == "M001"]
    assert len(m1_windows) == 5
    # windows where both M001 rows fall in the same window are triggered
    triggered = st.alert_windows(rows)
    assert triggered
    assert all(w["alert"] for w in triggered)
    both = [w for w in triggered if w["window_start"] == "2026-12-23 10:00:00" and w["machine_id"] == "M001"][0]
    assert both["count"] == 2
    assert both["avg_temperature"] == 80.0
    assert both["max_temperature"] == 90.0
    assert both["avg_vibration"] == 5.0
    assert both["max_vibration"] == 8.0
    assert both["avg_pression"] == 3.75
    assert both["min_pression"] == 2.5
    assert both["window_end"] == "2026-12-23 10:05:00"
    assert both["avg_temperature"] == 80.0  # not above 85 C
    assert not any("Température" in msg for msg in both["triggered"])
    assert any("Vibration" in msg for msg in both["triggered"])
    temp_rows, _ = st.parse_rows([_row("M001", "2026-12-23 10:00:00", temp=90.0, vib=2.0, press=5.0)])
    temp_alert = st.alert_windows(temp_rows)
    assert len(temp_alert) == 5
    assert all(w["count"] == 1 and w["avg_temperature"] == 90.0 for w in temp_alert)
    assert any("Température moyenne 90.0" in msg for msg in temp_alert[0]["triggered"])
    assert temp_alert[0]["severity"] == "avertissement"
    # M002 stays below every threshold -> 5 non-alert windows, severity normal
    m2_windows = [w for w in all_windows if w["machine_id"] == "M002"]
    assert len(m2_windows) == 5
    assert all(not w["alert"] for w in m2_windows)
    assert all(w["severity"] == "normal" for w in m2_windows)
    assert not any(w["machine_id"] == "M002" for w in triggered)

    severe = st.alert_windows(st.parse_rows([
        _row("M009", "2026-12-23 10:00:00", temp=98.0, vib=10.0, press=2.0, panne=1)
    ])[0])
    assert severe[0]["severity"] == "critique"
    assert "Pression moyenne 2.00 bar" in severe[0]["message"]

    custom = st.alert_windows(st.parse_rows([
        _row("M010", "2026-12-23 10:00:00", temp=70.0, vib=2.0, press=5.0)
    ])[0], thresholds={"temperature_avg_c": 65.0})
    assert len(custom) == 5
    assert all(w["alert"] for w in custom)


def test_transforms_feature_windows_match_model_contract():
    # Six 1-minute-spaced rows inside 10:00..10:05 so [10:00,10:30) contains all 6
    rows, _ = st.parse_rows([
        _row("M001", "2026-12-23 10:00:00", temp=60.0, vib=2.0, press=5.0),
        _row("M001", "2026-12-23 10:01:00", temp=62.0, vib=2.5, press=4.8),
        _row("M001", "2026-12-23 10:02:00", temp=64.0, vib=3.0, press=4.6),
        _row("M001", "2026-12-23 10:03:00", temp=66.0, vib=3.5, press=4.4),
        _row("M001", "2026-12-23 10:04:00", temp=68.0, vib=4.0, press=4.2),
        _row("M001", "2026-12-23 10:05:00", temp=70.0, vib=4.5, press=4.0),
    ])
    features = st.feature_windows(rows, min_count=3)
    assert features
    window = [f for f in features if f["window_start"] == "2026-12-23 10:00:00" and f["window_end"] == "2026-12-23 10:30:00"][0]
    assert window["count"] == 6
    assert window["machine_id"] == "M001"
    for name in st.FEATURE_COLS:
        assert name in window
    temps = [60.0, 62.0, 64.0, 66.0, 68.0, 70.0]
    mean = sum(temps) / 6
    std = math.sqrt(sum((x - mean) ** 2 for x in temps) / 6)
    assert window["temperature_mean_30m"] == round(mean, 6)
    assert window["temperature_max_30m"] == 70.0
    assert window["temperature_range_30m"] == 10.0
    assert window["temperature_std_30m"] == round(std, 6)
    assert window["vibration_mean_30m"] == 3.25
    assert window["vibration_range_30m"] == 2.5
    assert window["pression_max_30m"] == 5.0
    assert window["pression_range_30m"] == 1.0

    # min_count filters sparse windows
    sparse = [f for f in st.feature_windows(rows, min_count=5) if f["window_start"] == "2026-12-23 10:05:00"]
    assert sparse == [] or all(f["count"] >= 5 for f in sparse)
    assert st.feature_windows(rows[:1], min_count=3) == []


def test_transforms_stateful_process_tracks_stats_and_windows():
    tf = st.StreamTransforms(watermark_minutes=10, min_feature_count=3)
    first = tf.process([
        _row("M001", "2026-12-23 10:00:00", temp=90.0, vib=8.0, press=2.5),
        _row("M001", "2026-12-23 10:01:00", temp=91.0, vib=8.1, press=2.4),
        _row("M001", "2026-12-23 10:02:00", temp=92.0, vib=8.2, press=2.3),
        _row("M001", "2026-12-23 10:02:00", temp=92.0, vib=8.2, press=2.3),
        "garbage",
    ])
    assert first["stats"]["rows_in"] == 5
    assert first["stats"]["rows_valid"] == 4
    assert first["stats"]["rows_accepted"] == 3
    assert first["stats"]["dropped_duplicates"] == 1
    assert first["stats"]["dropped_invalid"] == 1
    assert first["watermark_ms"] == st.parse_event_ms("2026-12-23 09:52:00")
    assert first["alerts"]
    assert first["features"]
    feature = [f for f in first["features"] if f["window_start"] == "2026-12-23 10:00:00"][0]
    assert feature["count"] == 3
    assert feature["temperature_max_30m"] == 92.0

    second = tf.process([_row("M001", "2026-12-23 09:50:00", temp=60.0, vib=2.0, press=5.0)])
    assert second["rows"] == []
    assert second["alerts"] == [] and second["features"] == []
    assert second["stats"]["dropped_late"] == 1
