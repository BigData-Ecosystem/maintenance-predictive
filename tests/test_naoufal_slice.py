"""Tests for Naoufal's V4 primary (ML feature contract & API) and peer slices.

Covers the shared feature/label/split/weight contract and model manifest
validation, /api/model* API, generator quality audit and /api/quality report,
warehouse build validation, benchmark/plot validation helpers, streaming
inference helpers and /api/stream/predictions filters, plus the runner scripts.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _path in (
    ROOT,
    ROOT / "ml",
    ROOT / "generator",
    ROOT / "warehouse",
    ROOT / "streaming",
    ROOT / "backend",
):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from ml import features as feat  # noqa: E402
from generator import quality_audit as qa  # noqa: E402
from warehouse import build_warehouse as bw  # noqa: E402
from warehouse import plot_results as pr  # noqa: E402
from streaming import inference as si  # noqa: E402


def _artifact(name: str):
    return json.loads((ROOT / "data" / "artifacts" / name).read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# V4 primary — feature contract, label, split, weights and manifest
# ---------------------------------------------------------------------------

def test_feature_contract_and_vector_assembly():
    contract = feat.feature_contract()
    assert contract["schema"] == feat.CONTRACT_SCHEMA
    assert contract["features"] == feat.FEATURE_COLS
    assert contract["feature_count"] == 12
    assert len(contract["definitions"]) == 12
    assert {d["name"] for d in contract["definitions"]} == set(feat.FEATURE_COLS)
    assert {d["sensor"] for d in contract["definitions"]} == {"temperature", "vibration", "pression"}
    assert {d["stat"] for d in contract["definitions"]} == {"mean", "std", "max", "range"}
    assert contract["label"]["name"] == "panne_30min"
    assert contract["label"]["horizon_minutes"] == 30
    assert contract["split"]["strategy"] == "temporal_dates"
    assert contract["weights"]["default_max_weight"] == 30.0
    assert contract["deployment"]["default_threshold"] == 0.5
    assert contract["min_count"] == 5

    row = {name: float(i) for i, name in enumerate(feat.FEATURE_COLS)}
    row["temperature_mean_30m"] = float("nan")
    row["vibration_max_30m"] = "bad"
    row["pression_std_30m"] = None
    mapping = feat.feature_mapping(row)
    assert list(mapping) == feat.FEATURE_COLS
    assert mapping["temperature_mean_30m"] == 0.0
    assert mapping["vibration_max_30m"] == 0.0
    assert mapping["pression_std_30m"] == 0.0
    assert mapping["vibration_mean_30m"] == 4.0
    vector = feat.feature_vector(row)
    assert len(vector) == 12
    assert vector == [mapping[name] for name in feat.FEATURE_COLS]


def test_label_rule_and_window_filtering():
    end = 1_700_000_000.0
    assert feat.label_for_window(end, []) == 0
    # Failure before the window end or exactly at window_end + 30min is excluded.
    assert feat.label_for_window(end, [end - 1, end + 1800, end + 4000]) == 0
    assert feat.label_for_window(end, [end]) == 1
    assert feat.label_for_window(end, [end + 1799]) == 1

    assert feat.window_is_labelable(0, 5) is True
    assert feat.window_is_labelable(0, 4) is False
    assert feat.window_is_labelable(1, 30) is False
    assert feat.window_is_labelable(None, None) is False


def test_split_plan_and_leakage_checks():
    plan = feat.split_plan(["2026-12-23", "2026-12-21", "2026-12-22", "2026-12-21"], train_days=2)
    assert plan["strategy"] == "temporal_dates"
    assert plan["train_dates"] == ["2026-12-21", "2026-12-22"]
    assert plan["test_dates"] == ["2026-12-23"]
    assert plan["train_days"] == 2 and plan["test_days"] == 1
    checks = feat.leakage_checks(plan)
    assert checks and all(c["ok"] for c in checks), checks
    names = {c["name"] for c in checks}
    assert {"split.strategy", "split.has_train_test", "split.dates_disjoint", "split.temporal_order"} <= names

    # Requested train days is clamped so the test split is never empty.
    clamped = feat.split_plan(["2026-12-21", "2026-12-22"], train_days=5)
    assert clamped["train_dates"] == ["2026-12-21"]
    assert clamped["test_dates"] == ["2026-12-22"]

    single = feat.split_plan(["2026-12-22"], train_days=5)
    assert single["strategy"] == "chronological_70_30"
    assert single["train_dates"] == single["test_dates"] == ["2026-12-22"]
    single_checks = feat.leakage_checks(single)
    assert all(c["ok"] for c in single_checks), single_checks

    empty = feat.split_plan([])
    assert empty["strategy"] == "empty"
    assert not all(c["ok"] for c in feat.leakage_checks(empty))

    leaked = dict(plan, test_dates=["2026-12-22", "2026-12-23"])
    leaked_checks = {c["name"]: c for c in feat.leakage_checks(leaked)}
    assert leaked_checks["split.dates_disjoint"]["ok"] is False
    assert not all(c["ok"] for c in feat.leakage_checks({"strategy": "random"}))


def test_class_weight_info_caps_and_matches_manifest():
    info = feat.class_weight_info({"0": 90, "1": 10})
    assert info["strategy"] == "sqrt_balanced_capped"
    assert info["counts"] == {"0": 90, "1": 10}
    assert info["positive_rate"] == 0.1
    assert info["weights"]["0"] == round(min(30.0, (100 / 90) ** 0.5), 4)
    assert info["weights"]["1"] == round(min(30.0, (100 / 10) ** 0.5), 4)
    # Extreme imbalance is capped at max_weight.
    extreme = feat.class_weight_info({"0": 1_000_000, "1": 1}, max_weight=30.0)
    assert extreme["weights"]["1"] == 30.0
    assert extreme["weights"]["0"] == 1.0
    single_class = feat.class_weight_info({"0": 50, "1": 0})
    assert single_class["weights"] == {"0": 1.0, "1": 1.0}
    assert single_class["strategy"] == "none (single class)"

    manifest = _artifact("model_manifest.json")
    weight = manifest["training"]["params"]["weight"]
    expected = feat.class_weight_info(weight["counts"], weight["max_weight"])
    assert weight["weights"]["0"] == pytest.approx(expected["weights"]["0"], abs=0.01)
    assert weight["weights"]["1"] == pytest.approx(expected["weights"]["1"], abs=0.01)


def test_committed_model_manifest_validates_against_contract():
    manifest = _artifact("model_manifest.json")
    metrics = _artifact("model_metrics.json")
    report = feat.validate_model_contract(manifest, metrics)
    assert report["valid"] is True, report["issues"]
    assert report["failed"] == []
    assert report["checks_passed"] == report["checks_total"]
    assert report["checks_total"] >= 20
    names = {c["name"] for c in report["checks"]}
    assert {
        "manifest.schema",
        "features.exact_contract",
        "label.horizon_minutes",
        "split.dates_disjoint",
        "weights.formula_matches",
        "metrics.feature_importance_complete",
        "metrics.split_matches_manifest",
    } <= names

    # Missing manifest is invalid; mutations are detected.
    assert feat.validate_model_contract(None)["valid"] is False
    broken = json.loads(json.dumps(manifest))
    broken["feature_contract"]["features"] = broken["feature_contract"]["features"][:4]
    broken["label"]["horizon_minutes"] = 60
    bad = feat.validate_model_contract(broken, metrics)
    assert bad["valid"] is False
    failed_names = {c["name"] for c in bad["failed"]}
    assert "features.exact_contract" in failed_names
    assert "label.horizon_minutes" in failed_names


def test_model_api_exposes_contract_and_validation(tmp_path, monkeypatch):
    manifest = _artifact("model_manifest.json")
    metrics = _artifact("model_metrics.json")
    predictions = [
        {"key": "M001#1", "machine_id": "M001", "window_start": "2026-12-23 09:00:00", "window_end": "2026-12-23 09:30:00", "probability": 0.91, "prediction": 1, "actual_label": 1, "risk_level": "élevé", "count": 30},
        {"key": "M002#1", "machine_id": "M002", "window_start": "2026-12-23 09:00:00", "window_end": "2026-12-23 09:30:00", "probability": 0.25, "prediction": 0, "actual_label": 0, "risk_level": "faible", "count": 30},
    ]
    (tmp_path / "model_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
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
    assert body["contract"]["schema"] == feat.CONTRACT_SCHEMA
    assert body["contract"]["feature_count"] == 12
    assert body["manifest"]["schema"] == feat.MANIFEST_SCHEMA
    assert body["validation"]["valid"] is True
    assert body["validation"]["checks_total"] >= 20
    assert body["predictions_summary"]["total"] == 2

    res = client.get("/api/model/features")
    assert res.status_code == 200
    f = res.json()
    assert f["feature_names"] == feat.FEATURE_COLS
    assert f["min_count"] == 5
    assert len(f["definitions"]) == 12
    assert all("definition" in d for d in f["definitions"])
    assert f["contract"]["label"]["name"] == "panne_30min"
    assert f["deployment"]["default_threshold"] == 0.5
    assert f["manifest"]["schema"] == feat.MANIFEST_SCHEMA
    # Legacy keys remain available.
    assert f["available"] is True
    assert len(f["feature_columns"]) == 12


# ---------------------------------------------------------------------------
# V1 peer — generator quality audit & /api/quality
# ---------------------------------------------------------------------------

def test_quality_audit_committed_artifact_is_valid():
    audit = _artifact("quality_audit.json")
    assert audit["schema"] == qa.QUALITY_SCHEMA
    assert audit["valid"] is True, audit["issues"]
    assert audit["checks_total"] == 21
    assert audit["checks_passed"] == 21
    assert audit["checks_skipped"] == 0
    assert audit["issues"] == []
    assert audit["summary"]["rows_total"] == 34732
    assert audit["summary"]["machines"] == 12
    assert audit["summary"]["days"] == 2
    by_name = {c["name"]: c for c in audit["checks"]}
    assert by_name["summary.calibration"]["skipped"] is False
    assert by_name["summary.calibration"]["ok"] is True
    assert by_name["summary.file_sha256"]["skipped"] is False
    assert by_name["summary.file_sha256"]["ok"] is True
    assert by_name["raw.rows_match_summary"]["ok"] is True
    assert len(audit["digests"]) == 2
    assert all(len(d["sha256"]) == 64 and d["bytes"] > 0 for d in audit["digests"].values())


def test_quality_audit_helpers_and_cli(tmp_path):
    summary = _artifact("generator_summary_sample.json")
    raw_stats = qa.audit_local(ROOT / "data" / "sample" / "raw")
    assert raw_stats["rows"] == 34732
    identities = qa.file_identities(ROOT / "data" / "sample" / "raw")
    assert len(identities) == 2
    checks = qa.build_checks(summary, raw_stats, identities, raw_dir=ROOT / "data" / "sample" / "raw")
    assert all(c["ok"] for c in checks), [c for c in checks if not c["ok"]]
    # Missing calibration is skipped, never a failure.
    no_cal = json.loads(json.dumps(summary))
    no_cal.pop("calibration", None)
    checks_nocal = {c["name"]: c for c in qa.build_checks(no_cal, raw_stats, identities, raw_dir=ROOT / "data" / "sample" / "raw")}
    assert checks_nocal["summary.calibration"]["skipped"] is True
    assert qa.normalize_summary(summary)["rows_total"] == 34732

    out = tmp_path / "quality_audit.json"
    proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "generator" / "quality_audit.py"),
            "--input", str(ROOT / "data" / "sample" / "raw"),
            "--summary", str(ROOT / "data" / "artifacts" / "generator_summary_sample.json"),
            "--output", str(out),
            "--engine", "local",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "[quality-audit] OK" in proc.stdout
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["valid"] is True
    assert report["engine"] == "local"
    assert report["raw"]["rows"] == 34732


def test_quality_report_normalization_and_api_raw_keys(tmp_path, monkeypatch):
    generator = _artifact("generator_summary_sample.json")
    cleaning = {"raw_rows": 100, "valid_rows": 98, "clean_rows": 95, "duplicates_removed": 3, "invalid_rows": 2, "failure_rows": 4}
    audit = {"valid": True}
    warehouse = {"valid": True}
    (tmp_path / "generator_summary.json").write_text(json.dumps(generator), encoding="utf-8")
    (tmp_path / "cleaning_summary.json").write_text(json.dumps(cleaning), encoding="utf-8")
    (tmp_path / "quality_audit.json").write_text(json.dumps(audit), encoding="utf-8")
    (tmp_path / "warehouse_validation.json").write_text(json.dumps(warehouse), encoding="utf-8")

    report = qa.build_quality_report(
        audit, generator=generator, cleaning=cleaning, warehouse_validation=warehouse
    )
    assert report["schema"] == qa.REPORT_SCHEMA
    assert report["available"] is True and report["valid"] is True
    assert report["issues"] == []
    assert report["generator"]["machines"] == 12
    assert report["cleaning"]["clean_rows"] == 95
    assert report["warehouse_validation"]["valid"] is True
    assert qa.build_quality_report(None)["valid"] is False
    assert qa.build_quality_report({"valid": False})["valid"] is False

    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)
    res = client.get("/api/quality")
    assert res.status_code == 200
    body = res.json()
    # Raw artifacts stay byte-for-byte identical to the JSON files.
    assert body["audit"] == audit
    assert body["warehouse_validation"] == warehouse
    assert body["generator"] == generator
    assert body["cleaning"] == cleaning
    assert body["valid"] is True
    assert body["issues"] == []
    assert body["report"]["valid"] is True
    assert body["report"]["generator"]["rows_total"] == 34732
    assert body["report"]["cleaning"]["duplicates_removed"] == 3


# ---------------------------------------------------------------------------
# V2 peer — warehouse build validation & disk layout
# ---------------------------------------------------------------------------

def _build_summary_fixture() -> tuple[dict, dict]:
    summary = bw.assemble_build_summary(
        generated_at="2026-12-23 11:00:00",
        build_seconds=4.321,
        input_path="/app/data/clean",
        rows_clean=200,
        distinct_machines=3,
        distinct_days=2,
        failure_rows=7,
        partitions=[{"dt": "2026-12-22", "measures": 80}, {"dt": "2026-12-23", "measures": 120}],
        clean_bytes=20_000,
        parquet_bytes=5_000,
        daily_bytes=1_200,
        daily_rows=4,
        queries=[{"name": "daily_overview", "title": "Vue quotidienne"}],
        query_results=[
            {
                "name": "daily_overview",
                "title": "Vue quotidienne",
                "row_count": 2,
                "elapsed_ms": 12.5,
                "columns": ["dt", "measures"],
                "rows": [["2026-12-22", 80], ["2026-12-23", 120]],
                "sql": "SELECT 1",
            }
        ],
    )
    queries_doc = {
        "generated_at": "2026-12-23 11:00:00",
        "source_rows": 200,
        "queries": [
            {
                "name": "daily_overview",
                "title": "Vue quotidienne",
                "row_count": 2,
                "elapsed_ms": 12.5,
                "columns": ["dt", "measures"],
                "rows": [["2026-12-22", 80], ["2026-12-23", 120]],
                "sql": "SELECT 1",
            }
        ],
    }
    return summary, queries_doc


def test_build_warehouse_helpers_and_committed_artifacts():
    assert bw.partition_plan(["2026-12-23", "2026-12-22", "2026-12-22"]) == [
        {"dt": "2026-12-22", "measures": 0},
        {"dt": "2026-12-23", "measures": 0},
    ]
    summary, queries_doc = _build_summary_fixture()
    assert summary["totals"]["partitions"] == 2
    report = bw.validate_build_summary(summary, queries_doc)
    assert report["valid"] is True, report["issues"]
    assert report["checks_passed"] == report["checks_total"] == 15

    committed = bw.validate_build_summary(
        _artifact("warehouse_summary.json"), _artifact("queries_results.json")
    )
    assert committed["valid"] is True, committed["issues"]
    assert committed["checks_passed"] == committed["checks_total"] == 15

    broken = json.loads(json.dumps(summary))
    broken["partitions"][0]["measures"] = 1
    broken["storage"]["compression_ratio_parquet_vs_csv"] = 99.0
    broken["queries"][0]["rows"] = 999
    bad = bw.validate_build_summary(broken, queries_doc)
    assert bad["valid"] is False
    failed = {c["name"] for c in bad["failed"]}
    assert {"partitions.unique_dates_sum", "storage.ratio_consistent", "queries_summary_rows_match"} <= failed
    assert bw.validate_build_summary(None)["valid"] is False
    assert bw.validate_build_summary(summary, {"queries": ["not-a-dict"], "source_rows": 200})["valid"] is False


def test_disk_layout_checks_detect_parquet_partitions(tmp_path):
    summary, queries_doc = _build_summary_fixture()
    for dt in ("2026-12-22", "2026-12-23"):
        part_dir = tmp_path / "parquet" / "clean" / f"dt={dt}"
        part_dir.mkdir(parents=True)
        (part_dir / "part-00000.parquet").write_bytes(b"PAR1dataPAR1")
        (part_dir / "_SUCCESS").write_text("", encoding="utf-8")
    daily = tmp_path / "parquet" / "machine_daily"
    daily.mkdir(parents=True)
    (daily / "part-00000.parquet").write_bytes(b"PAR1dailyPAR1")

    report = bw.validate_build_summary(summary, queries_doc, warehouse_dir=tmp_path)
    assert report["valid"] is True, report["issues"]
    assert report["checks_passed"] == 22
    assert any(c["name"] == "disk.clean_parquet_magic" and c["ok"] for c in report["checks"])

    # Missing partition and corrupt magic are detected.
    (tmp_path / "parquet" / "clean" / "dt=2026-12-23" / "part-00000.parquet").write_bytes(b"NOPE")
    bad = bw.validate_build_summary(summary, queries_doc, warehouse_dir=tmp_path)
    assert bad["valid"] is False
    failed = {c["name"] for c in bad["failed"]}
    assert {"disk.clean_parquet_magic", "disk.clean_partitions_non_empty"} <= failed


# ---------------------------------------------------------------------------
# V3 peer — benchmark / plots validation and API extras
# ---------------------------------------------------------------------------

def test_benchmark_and_plots_validation_helpers(tmp_path):
    benchmark = _artifact("benchmark.json")
    summary = pr.benchmark_summary(benchmark)
    assert summary["available"] is True
    assert summary["consistent_results"] is True
    # Le "format le plus rapide" varie selon les mesures ; le gain durable à
    # vérifier est qu'un des deux formats Parquet devance le CSV.
    assert summary["fastest_format"] in ("parquet", "parquet_partitioned")
    assert [f["format"] for f in summary["formats"]] == ["csv", "parquet", "parquet_partitioned"]
    series = pr.benchmark_series(benchmark)
    assert len(series["labels"]) == 3
    assert len(series["full_scan_ms"]) == 3
    assert all(v > 0 for v in series["full_scan_ms"])
    bench_report = pr.validate_benchmark(benchmark)
    assert bench_report["valid"] is True, bench_report["issues"]
    assert pr.benchmark_summary(None)["available"] is False
    assert pr.validate_benchmark(None)["valid"] is False
    broken = json.loads(json.dumps(benchmark))
    broken["formats"][0]["storage_kb"] = 0
    assert pr.validate_benchmark(broken)["valid"] is False

    committed_plots = pr.validate_plots_dir(ROOT / "data" / "artifacts" / "plots")
    assert committed_plots["valid"] is True, committed_plots["issues"]
    assert set(committed_plots["files"]) == set(pr.PLOT_FILENAMES)
    meta = pr.plot_meta(["daily_activity.png"], generated_at="2026-12-23 11:00:00")
    assert meta["files"][0]["title"] == pr.PLOT_TITLES["daily_activity.png"]

    empty_plots = tmp_path / "plots"
    empty_plots.mkdir()
    assert pr.validate_plots_dir(empty_plots)["valid"] is False
    (empty_plots / "daily_activity.png").write_bytes(b"not-a-png")
    (empty_plots / "plots_meta.json").write_text(json.dumps({"files": []}), encoding="utf-8")
    assert pr.validate_plots_dir(empty_plots)["valid"] is False


def test_benchmark_and_plots_api_extras(tmp_path, monkeypatch):
    (tmp_path / "benchmark.json").write_text(
        json.dumps(_artifact("benchmark.json")), encoding="utf-8"
    )
    (tmp_path / "plots").mkdir()
    for p in (ROOT / "data" / "artifacts" / "plots").iterdir():
        (tmp_path / "plots" / p.name).write_bytes(p.read_bytes())

    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)

    res = client.get("/api/warehouse/benchmark")
    assert res.status_code == 200
    body = res.json()
    assert body["available"] is True
    assert body["validation"]["valid"] is True
    assert body["summary"]["fastest_format"] in ("parquet", "parquet_partitioned")
    assert len(body["series"]["labels"]) == 3
    # Legacy keys remain available.
    assert len(body["formats"]) == 3
    assert body["dataset"]["rows"] > 0

    res = client.get("/api/warehouse/plots")
    assert res.status_code == 200
    plots = res.json()
    assert plots["available"] is True
    assert plots["total"] == 5
    assert plots["validation"]["valid"] is True
    assert plots["summary"]["valid"] is True
    assert all(p["name"] and p["title"] and p["url"] for p in plots["plots"])


# ---------------------------------------------------------------------------
# V5 peer — streaming inference helpers & /api/stream/predictions
# ---------------------------------------------------------------------------

def test_streaming_inference_manifest_and_contract_helpers():
    manifest = _artifact("model_manifest.json")
    report = si.validate_manifest(manifest)
    assert report["valid"] is True, report["issues"]
    assert report["checks_total"] == 22
    assert report["checks_passed"] == 22
    assert si.manifest_default_threshold(manifest) == 0.5
    assert si.manifest_default_threshold(None) == 0.5
    bad = json.loads(json.dumps(manifest))
    bad["deployment"]["default_threshold"] = 1.5
    bad_report = si.validate_manifest(bad)
    assert bad_report["valid"] is False
    assert any("deployment.default_threshold" in issue for issue in bad_report["issues"])
    assert si.validate_manifest(None)["valid"] is False

    assert si.risk_level(0.9) == "élevé"
    assert si.risk_level(0.7) == "élevé"
    assert si.risk_level(0.4) == "moyen"
    assert si.risk_level(0.39) == "faible"

    assert si.extract_probability(None) == 0.0
    assert si.extract_probability(0.7) == 0.7
    assert si.extract_probability([0.2, 0.83]) == 0.83
    assert si.extract_probability({1: 0.61}) == 0.61
    assert si.extract_probability({"probability": 0.44}) == 0.44

    class FakeVector:
        def toArray(self):
            return [0.1, 0.77]

    assert si.extract_probability(FakeVector()) == 0.77

    row = {name: float(i) for i, name in enumerate(feat.FEATURE_COLS)}
    row["temperature_mean_30m"] = None
    assert si.feature_input_mapping(row)["temperature_mean_30m"] == 0.0
    assert si.assemble_feature_vector(row) == feat.feature_vector(row)
    assert si.FEATURE_COLS == feat.FEATURE_COLS


def test_streaming_inference_records_and_summaries():
    record = si.assemble_prediction_record(
        {
            "machine_id": "M001",
            "window_start": "2026-12-23 09:35:00",
            "window_end": "2026-12-23 10:05:00",
            "probability": [0.2, 0.83],
            "count": 180,
        },
        threshold=0.5,
    )
    assert record["machine_id"] == "M001"
    assert record["probability"] == 0.83
    assert record["prediction"] == 1
    assert record["risk_level"] == "élevé"
    assert record["key"].startswith("M001#") and len(record["key"].split("#")[1]) == 13
    assert record["source"] == "spark-mllib-streaming"
    # Same machine/window always maps to the same HBase key (upsert idempotent).
    again = si.assemble_prediction_record(
        {
            "machine_id": "M001",
            "window_start": "2026-12-23 09:35:00",
            "window_end": "2026-12-23 10:05:00",
            "probability": 0.7,
            "count": 175,
        }
    )
    assert again["key"] == record["key"]

    below = si.assemble_prediction_record(
        {
            "machine_id": "M002",
            "window_start": "2026-12-23 09:35:00",
            "window_end": "2026-12-23 10:05:00",
            "probability": 0.2,
            "count": 12,
        }
    )
    assert below["prediction"] == 0 and below["risk_level"] == "faible"

    hbase_rows = si.hbase_rows_from_records([record, below])
    assert hbase_rows[0][0] == record["key"]
    assert hbase_rows[0][1]["machine_id"] == "M001"
    assert set(hbase_rows[0][1]) == {
        "machine_id", "window_start", "window_end", "probability", "prediction", "risk_level"
    }

    rows = [
        {"machine_id": "M001", "window_end": "2026-12-23 10:05:00", "probability": 0.83, "prediction": 1, "risk_level": "élevé", "count": 180},
        {"machine_id": "M002", "window_end": "2026-12-23 09:05:00", "probability": 0.42, "prediction": 0, "risk_level": "moyen", "count": 30},
        {"machine_id": "M003", "window_end": "2026-12-23 08:05:00", "probability": 0.10, "prediction": 0, "risk_level": "faible", "count": 5},
    ]
    assert [r["machine_id"] for r in si.filter_predictions(rows, machine_id="m001")] == ["M001"]
    assert [r["machine_id"] for r in si.filter_predictions(rows, risk_level="moyen")] == ["M002"]
    assert [r["machine_id"] for r in si.filter_predictions(rows, prediction=1)] == ["M001"]
    assert [r["machine_id"] for r in si.filter_predictions(rows, min_probability=0.4)] == ["M001", "M002"]
    assert [r["machine_id"] for r in si.filter_predictions(rows, window_from="2026-12-23 09:00:00")] == ["M001", "M002"]
    assert [r["machine_id"] for r in si.sort_predictions(rows, "count", "asc")] == ["M003", "M002", "M001"]
    assert [r["machine_id"] for r in si.sort_predictions(rows, "machine_id", "asc")] == ["M001", "M002", "M003"]
    with pytest.raises(ValueError):
        si.sort_predictions(rows, "unknown", "desc")
    summary = si.summarize_predictions(rows)
    assert summary["total"] == 3
    assert summary["machines"] == 3
    assert summary["high_risk"] == 1 and summary["medium_risk"] == 1 and summary["low_risk"] == 1
    assert summary["high_risk_machines"] == ["M001"]
    assert summary["predicted_positives"] == 1
    assert summary["max_probability"] == 0.83
    assert summary["top_prediction"]["machine_id"] == "M001"


def test_stream_predictions_api_filters_sort_pagination(tmp_path, monkeypatch):
    predictions = [
        {"machine_id": "M001", "window_start": "2026-12-23 09:35:00", "window_end": "2026-12-23 10:05:00", "probability": 0.83, "prediction": 1, "risk_level": "élevé", "count": 180},
        {"machine_id": "M002", "window_start": "2026-12-23 08:35:00", "window_end": "2026-12-23 09:05:00", "probability": 0.42, "prediction": 0, "risk_level": "moyen", "count": 30},
        {"machine_id": "M001", "window_start": "2026-12-23 07:35:00", "window_end": "2026-12-23 08:05:00", "probability": 0.12, "prediction": 0, "risk_level": "faible", "count": 12},
    ]
    (tmp_path / "stream_predictions.json").write_text(json.dumps(predictions), encoding="utf-8")

    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)

    res = client.get("/api/stream/predictions")
    assert res.status_code == 200
    body = res.json()
    assert body["total"] == 3
    assert body["returned"] == 3
    assert body["sort"] == "probability" and body["order"] == "desc"
    assert [p["machine_id"] for p in body["predictions"]] == ["M001", "M002", "M001"]
    assert body["summary"]["total"] == 3
    assert body["filtered_summary"]["total"] == 3
    assert body["available"] is True

    res = client.get("/api/stream/predictions?machine_id=M001&risk_level=élevé")
    assert res.status_code == 200
    assert res.json()["total"] == 1
    assert res.json()["predictions"][0]["probability"] == 0.83

    res = client.get("/api/stream/predictions?prediction=0&min_probability=0.2&max_probability=0.5")
    assert res.status_code == 200
    assert res.json()["total"] == 1
    assert res.json()["predictions"][0]["machine_id"] == "M002"

    res = client.get("/api/stream/predictions?sort=count&order=asc&limit=2&offset=1")
    assert res.status_code == 200
    page = res.json()
    assert page["total"] == 3 and page["returned"] == 2
    assert page["offset"] == 1 and page["limit"] == 2
    assert [p["count"] for p in page["predictions"]] == [30, 180]
    assert page["filtered_summary"]["total"] == 3

    res = client.get("/api/stream/predictions?window_from=2026-12-23 09:00:00&window_to=2026-12-23")
    assert res.status_code == 200
    assert res.json()["total"] == 2

    assert client.get("/api/stream/predictions?sort=unknown").status_code == 422
    assert client.get("/api/stream/predictions?order=sideways").status_code == 422
    assert client.get("/api/stream/predictions?risk_level=inconnu").status_code == 422
    assert client.get("/api/stream/predictions?min_probability=0.8&max_probability=0.2").status_code == 422
    assert client.get("/api/stream/predictions?window_from=bad-date").status_code == 422
    assert client.get("/api/stream/predictions?window_from=2026-12-24&window_to=2026-12-23").status_code == 422
    assert client.get("/api/stream/predictions?prediction=2").status_code == 422
    assert client.get("/api/stream/predictions?offset=-1").status_code == 422


# ---------------------------------------------------------------------------
# Runner scripts and module import smoke tests
# ---------------------------------------------------------------------------

def test_runner_scripts_and_makefile_targets():
    scripts = {
        "run_quality_audit.sh": ("QUALITY_ENGINE", "quality_audit.py"),
        "run_warehouse.sh": ("validate.py", "warehouse_validation.json"),
        "run_streaming.sh": ("--manifest", "MODEL_MANIFEST", "PREDICTION_THRESHOLD"),
    }
    for name, needles in scripts.items():
        path = ROOT / "deploy" / "scripts" / name
        assert path.is_file(), name
        assert os.access(path, os.X_OK), name
        text = path.read_text(encoding="utf-8")
        for needle in needles:
            assert needle in text, (name, needle)

    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    assert "quality-audit:" in makefile
    assert "run_quality_audit.sh" in makefile


def test_streaming_and_audit_modules_import_without_pyspark():
    proc = subprocess.run(
        [sys.executable, str(ROOT / "streaming" / "spark_streaming.py"), "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "--manifest" in proc.stdout
    assert "--prediction-threshold" in proc.stdout

    proc = subprocess.run(
        [sys.executable, str(ROOT / "generator" / "quality_audit.py"), "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "--engine" in proc.stdout
