"""Tests for Motee's V5 primary (Structured Streaming job) and peer slices.

Covers the streaming manifest gate, checkpoint recovery, pure state/alert/
prediction record builders, JSON fallback + HBase sink integration, the stream
emitter validation CLI, batch export manifest/checksums verification, the
benchmark validation helpers and the offline/streaming feature parity checker,
plus the runner scripts and `/api/model/features` parity exposure.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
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
    ROOT / "mapreduce",
    ROOT / "backend",
):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from generator import stream as gen_stream  # noqa: E402
from mapreduce import export_hdfs_batch as export_mod  # noqa: E402
from ml import parity_check as pc  # noqa: E402
from ml import features as ml_features  # noqa: E402
from streaming import spark_streaming as ss  # noqa: E402
from streaming import transforms as st  # noqa: E402
from warehouse import benchmark as bench_mod  # noqa: E402


def _artifact(name: str):
    return json.loads((ROOT / "data" / "artifacts" / name).read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# V5 primary — streaming manifest gate, checkpoints and sink integration
# ---------------------------------------------------------------------------

def test_manifest_gate_and_validation_artifact(tmp_path):
    manifest_path = ROOT / "data" / "artifacts" / "model_manifest.json"
    manifest = _artifact("model_manifest.json")
    model_dir = tmp_path / "random_forest"
    model_dir.mkdir()

    gate = ss.manifest_gate(manifest_path, model_path=model_dir)
    assert gate["valid"] is True
    assert gate["model_present"] is True
    assert gate["predictions_enabled"] is True
    assert gate["threshold"] == 0.5
    assert gate["validation"]["checks_total"] >= 20
    assert gate["issues"] == []

    payload = ss.write_manifest_validation(tmp_path, gate)
    out = tmp_path / "stream_manifest_validation.json"
    assert out.exists()
    assert not list(tmp_path.glob("*.tmp"))
    saved = json.loads(out.read_text(encoding="utf-8"))
    assert saved["schema"] == ss.STREAM_MANIFEST_SCHEMA
    assert saved["valid"] is True
    assert saved["predictions_enabled"] is True
    assert saved["threshold"] == 0.5
    assert saved["model_present"] is True
    assert payload["validation"] == gate["validation"]

    # Explicit threshold override is preserved for the prediction query.
    override = ss.manifest_gate(manifest_path, model_path=model_dir, threshold=0.72)
    assert override["threshold"] == 0.72
    assert override["predictions_enabled"] is True

    # Missing model directory disables predictions but keeps manifest validation.
    missing_model = ss.manifest_gate(manifest_path, model_path=tmp_path / "absent")
    assert missing_model["valid"] is True
    assert missing_model["model_present"] is False
    assert missing_model["predictions_enabled"] is False

    # Invalid manifest is reported and disables predictions.
    broken = json.loads(json.dumps(manifest))
    broken["feature_contract"]["features"] = broken["feature_contract"]["features"][:4]
    broken["deployment"]["default_threshold"] = 1.5
    bad_gate = ss.manifest_gate(manifest=broken, model_path=model_dir)
    assert bad_gate["valid"] is False
    assert bad_gate["predictions_enabled"] is False
    assert any("features.exact_contract" in issue for issue in bad_gate["issues"])

    absent = ss.manifest_gate(tmp_path / "nope.json", model_path=model_dir)
    assert absent["valid"] is False
    assert absent["predictions_enabled"] is False
    assert absent["manifest"] is None


def test_checkpoint_paths_and_reset_recovery(tmp_path):
    base = tmp_path / "checkpoints"
    paths = ss.checkpoint_paths(base)
    assert set(paths) == {"state", "alerts", "predictions"}
    assert paths["state"] == base / "state"

    restored = ss.prepare_checkpoint_dirs(base, reset=False)
    assert base.is_dir()
    assert restored == paths
    assert not (base / "state").exists()

    for name in ("state", "alerts", "predictions"):
        (base / name).mkdir(parents=True, exist_ok=True)
        (base / name / "part-000").write_text("checkpoint", encoding="utf-8")

    kept = ss.prepare_checkpoint_dirs(base, reset=False)
    assert (kept["state"] / "part-000").exists()

    reset = ss.prepare_checkpoint_dirs(base, reset=True)
    assert reset == paths
    assert base.is_dir()
    for name in ("state", "alerts", "predictions"):
        assert not (base / name).exists()


def test_state_alert_prediction_records_from_rows():
    rows = [
        {
            "machine_id": "M001",
            "event_ts": "2026-12-22 09:55:00",
            "temperature": 55.0,
            "vibration": 1.0,
            "pression": 6.0,
            "panne": 0,
        },
        {
            "machine_id": "M001",
            "event_ts": "2026-12-22 10:05:00",
            "temperature": 90.0,
            "vibration": 8.0,
            "pression": 2.6,
            "panne": 1,
        },
        {
            "machine_id": "M002",
            "event_ts": "2026-12-22 10:06:00",
            "temperature": 64.0,
            "vibration": 7.6,
            "pression": 4.8,
            "panne": 0,
        },
    ]
    states = ss.state_records_from_rows(rows)
    assert [s["machine_id"] for s in states] == ["M002", "M001"]
    m001 = next(s for s in states if s["machine_id"] == "M001")
    assert m001["event_time"] == "2026-12-22 10:05:00"
    assert m001["temperature"] == 90.0 and m001["panne"] == 1

    state_rows = ss.state_hbase_rows_from_records(states, now_iso="2026-12-22 10:07:00")
    assert len(state_rows) == 2
    key, columns = state_rows[1]
    assert key == ss.hbase_row_key("M001", ss.value_to_ms("2026-12-22 10:05:00"))
    assert key.startswith("M001#") and len(key.split("#")[1]) == 13
    assert columns["machine_id"] == "M001"
    assert columns["panne"] == 1
    assert columns["updated_at"] == "2026-12-22 10:07:00"

    alert_rows = [
        {
            "machine_id": "M001",
            "window_start": "2026-12-22 10:00:00",
            "window_end": "2026-12-22 10:05:00",
            "avg_temperature": 95.0,
            "max_temperature": 101.0,
            "avg_vibration": 8.1,
            "max_vibration": 9.0,
            "avg_pression": 2.5,
            "min_pression": 2.1,
            "max_panne": 1,
            "count": 30,
        }
    ]
    alerts = ss.alert_records_from_rows(alert_rows)
    assert len(alerts) == 1
    assert alerts[0]["severity"] == "critique"
    assert alerts[0]["window_start"] == "2026-12-22 10:00:00"
    assert "Température moyenne 95.0" in alerts[0]["message"]
    alert_hbase = ss.alert_hbase_rows_from_records(alerts)
    assert alert_hbase[0][0] == alerts[0]["key"]
    assert alert_hbase[0][1]["avg_temperature"] == 95.0
    assert alert_hbase[0][1]["max_panne"] == 1

    pred_rows = [
        {
            "machine_id": "M001",
            "window_start": "2026-12-22 09:35:00",
            "window_end": "2026-12-22 10:05:00",
            "probability": 0.91,
            "count": 180,
        },
        {
            "machine_id": "M002",
            "window_start": "2026-12-22 09:36:00",
            "window_end": "2026-12-22 10:06:00",
            "probability": 0.42,
            "count": 180,
        },
    ]
    predictions = ss.prediction_records_from_rows(pred_rows, threshold=0.5)
    assert predictions[0]["prediction"] == 1
    assert predictions[0]["risk_level"] == "élevé"
    assert predictions[0]["key"].startswith("M001#")
    assert predictions[1]["prediction"] == 0 and predictions[1]["risk_level"] == "moyen"

    strict = ss.prediction_records_from_rows(pred_rows, threshold=0.8)
    assert [p["prediction"] for p in strict] == [1, 0]
    assert predictions[0]["key"] == ss.prediction_records_from_rows(pred_rows)[0]["key"]


class _FakeBatch:
    def __init__(self, calls, table):
        self.calls = calls
        self.table = table

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def put(self, key, payload):
        self.calls.append((self.table, key.decode("utf-8"), payload))


class _FakeTable:
    def __init__(self, calls, name):
        self.calls = calls
        self.name = name

    def batch(self, batch_size=50):
        return _FakeBatch(self.calls, self.name)


class _FakeConnection:
    def __init__(self, host, port=None, timeout=None, *, calls=None):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.calls = calls if calls is not None else []
        self.opened = False
        self.closed = False

    def open(self):
        self.opened = True

    def table(self, name):
        return _FakeTable(self.calls, name)

    def close(self):
        self.closed = True


def test_write_fallback_artifacts_json_and_hbase_sink(tmp_path):
    states = [
        {
            "machine_id": "M001",
            "event_time": "2026-12-22 10:05:00",
            "temperature": 90.0,
            "vibration": 8.0,
            "pression": 2.6,
            "panne": 1,
        }
    ]
    alerts = [
        {
            "key": "M001#0000000000001",
            "machine_id": "M001",
            "window_start": "2026-12-22 10:00:00",
            "window_end": "2026-12-22 10:05:00",
            "severity": "critique",
            "alert_type": "Température moyenne 95.0 °C > 85 °C",
            "message": "Température moyenne 95.0 °C > 85 °C",
            "avg_temperature": 95.0,
            "max_temperature": 101.0,
            "avg_vibration": 8.1,
            "max_vibration": 9.0,
            "avg_pression": 2.5,
            "min_pression": 2.1,
            "max_panne": 1,
            "count": 30,
        }
    ]
    predictions = [
        {
            "key": "M001#8201979699999",
            "machine_id": "M001",
            "window_start": "2026-12-22 09:35:00",
            "window_end": "2026-12-22 10:05:00",
            "probability": 0.91,
            "prediction": 1,
            "risk_level": "élevé",
            "count": 180,
            "source": "spark-mllib-streaming",
        }
    ]

    calls: list = []
    factory = lambda host, port=None, timeout=None: _FakeConnection(  # noqa: E731
        host, port, timeout, calls=calls
    )
    out = tmp_path / "out"
    result = ss.write_fallback_artifacts(
        out,
        states=states,
        alerts=alerts,
        predictions=predictions,
        use_hbase=True,
        connection_factory=factory,
        now_iso="2026-12-22 10:07:00",
    )
    assert result["ok"] is True and result["fallback_written"] is True
    assert result["hbase_ok"] is True
    assert result["json"] == {"state": 1, "alerts": 1, "predictions": 1}
    assert result["hbase"] == {"state": True, "alerts": True, "predictions": True}
    for name in (
        "live_state.json",
        "alerts.json",
        "alerts_summary.json",
        "stream_predictions.json",
    ):
        assert (out / name).exists(), name
    by_table: dict[str, list] = {}
    for table, key, payload in calls:
        by_table.setdefault(table, []).append((key, payload))
    assert set(by_table) == {"machine_state", "alerts", "predictions"}
    assert by_table["machine_state"][0][0].startswith("M001#")
    assert b"cf:temperature" in by_table["machine_state"][0][1]
    assert by_table["alerts"][0][0] == "M001#0000000000001"
    assert by_table["predictions"][0][0] == "M001#8201979699999"

    # HBase outage must not lose JSON fallback artifacts.
    def failing_factory(host, port=None, timeout=None):
        raise RuntimeError("HBase down")

    broken_out = tmp_path / "fallback"
    failed = ss.write_fallback_artifacts(
        broken_out,
        states=states,
        alerts=alerts,
        predictions=predictions,
        use_hbase=True,
        connection_factory=failing_factory,
    )
    assert failed["ok"] is True and failed["fallback_written"] is True
    assert failed["hbase_ok"] is False
    assert failed["hbase"] == {"state": False, "alerts": False, "predictions": False}
    assert (broken_out / "live_state.json").exists()
    assert (broken_out / "alerts.json").exists()
    assert (broken_out / "stream_predictions.json").exists()

    no_hbase = ss.write_fallback_artifacts(tmp_path / "nohbase", states=states, use_hbase=False)
    assert no_hbase["hbase_ok"] is True
    assert no_hbase["hbase"] == {"state": None, "alerts": None, "predictions": None}


# ---------------------------------------------------------------------------
# V1 peer — stream emitter metadata, injection counters and validation CLI
# ---------------------------------------------------------------------------

def test_stream_emitter_validation_and_atomic_metadata(tmp_path):
    out = tmp_path / "stream"
    meta = tmp_path / "stream_meta.json"
    proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "generator" / "stream.py"),
            "--output",
            str(out),
            "--steps",
            "36",
            "--machines",
            "3",
            "--batch-seconds",
            "0",
            "--metadata",
            str(meta),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert not list(out.glob("*.tmp"))
    assert not list(tmp_path.glob("*.tmp"))
    assert meta.exists()
    metadata = json.loads(meta.read_text(encoding="utf-8"))
    assert metadata["schema"] == gen_stream.STREAM_SCHEMA
    assert metadata["files"] == 36
    assert metadata["machines"] == 3
    assert metadata["duplicates_injected"] > 0
    assert metadata["missing_cells_injected"] > 0
    assert metadata["late_events_injected"] > 0
    assert metadata["failure_rows"] > 0
    assert len(metadata["files_detail"]) == 36
    assert all(len(item["sha256"]) == 64 for item in metadata["files_detail"])
    assert sum(item["rows"] for item in metadata["files_detail"]) == metadata["rows"]
    first = out / metadata["files_detail"][0]["name"]
    assert metadata["files_detail"][0]["sha256"] == hashlib.sha256(first.read_bytes()).hexdigest()
    assert metadata["files_detail"][0]["bytes"] == first.stat().st_size

    summary = gen_stream.stream_summary(out)
    assert summary["files"] == 36
    assert summary["rows"] == metadata["rows"]
    assert summary["duplicates"] == metadata["duplicates_injected"]
    assert summary["missing_cells"] == metadata["missing_cells_injected"]
    assert summary["late_events"] == metadata["late_events_injected"]
    assert summary["failure_rows"] == metadata["failure_rows"]
    assert summary["tmp_files"] == []

    report = gen_stream.validate_stream(out, metadata_path=meta)
    assert report["valid"] is True, report["issues"]
    assert report["schema"] == gen_stream.VALIDATION_SCHEMA
    assert report["checks_passed"] == report["checks_total"] == 20

    validation_out = tmp_path / "stream_validation_cli.json"
    proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "generator" / "stream.py"),
            "--validate-dir",
            str(out),
            "--metadata",
            str(meta),
            "--validation-output",
            str(validation_out),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    saved = json.loads(validation_out.read_text(encoding="utf-8"))
    assert saved["valid"] is True and saved["checks_passed"] == 20

    # Leftover .csv.tmp breaks atomicity check.
    stale = out / "stream_9999.csv.tmp"
    stale.write_text("partial", encoding="utf-8")
    bad_tmp = gen_stream.validate_stream(out, metadata_path=meta)
    assert bad_tmp["valid"] is False
    assert "stream.no_tmp_files" in bad_tmp["issues"][0]
    stale.unlink()

    # Tampered metadata counters/files are detected; CLI exits 3.
    bad_meta = tmp_path / "bad_meta.json"
    broken = json.loads(json.dumps(metadata))
    broken["rows"] = metadata["rows"] + 1
    broken["files_detail"][0]["sha256"] = "0" * 64
    bad_meta.write_text(json.dumps(broken), encoding="utf-8")
    bad_report = gen_stream.validate_stream(out, metadata_path=bad_meta)
    failed_names = {c["name"] for c in bad_report["failed"]}
    assert {"metadata.rows", "metadata.files_detail"} <= failed_names
    proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "generator" / "stream.py"),
            "--validate-dir",
            str(out),
            "--metadata",
            str(bad_meta),
            "--validation-output",
            str(tmp_path / "bad_validation.json"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 3
    assert json.loads((tmp_path / "bad_validation.json").read_text(encoding="utf-8"))["valid"] is False

    # Atomic JSON helper leaves no temporary file behind.
    atomic_target = tmp_path / "atomic.json"
    gen_stream.atomic_write_json(atomic_target, {"ok": True})
    assert json.loads(atomic_target.read_text(encoding="utf-8")) == {"ok": True}
    assert not list(tmp_path.glob("atomic.json*.tmp"))


# ---------------------------------------------------------------------------
# V2 peer — batch export manifest, checksums and verification
# ---------------------------------------------------------------------------

def test_export_batch_manifest_and_verification(tmp_path):
    committed = _artifact("batch_export_manifest.json")
    assert committed["schema"] == export_mod.MANIFEST_SCHEMA
    assert committed["valid"] is True
    assert committed["checks_passed"] == committed["checks_total"] >= 17
    assert committed["issues"] == []
    assert committed["counts"]["clean_rows"] == 34130
    verification = _artifact("batch_export_verification.json")
    assert verification["schema"] == export_mod.VERIFICATION_SCHEMA
    assert verification["valid"] is True
    assert verification["checks_passed"] == verification["checks_total"] == 5

    art = tmp_path / "artifacts"
    art.mkdir()
    for name in (
        "cleaning_summary.json",
        "daily_stats.json",
        "daily_stats.csv",
        "batch_summary.json",
    ):
        shutil.copy2(ROOT / "data" / "artifacts" / name, art / name)

    manifest = export_mod.build_export_manifest(None, art)
    assert manifest["valid"] is True, manifest["issues"]
    assert manifest["checks_passed"] == manifest["checks_total"] == 17
    for name, info in manifest["files"].items():
        assert info["exists"] and info["bytes"] > 0 and len(info["sha256"]) == 64
        assert info["sha256"] == hashlib.sha256((art / name).read_bytes()).hexdigest()
    (art / "batch_export_manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8"
    )
    verified = export_mod.verify_export(art)
    assert verified["valid"] is True, verified["issues"]
    assert verified["checks_total"] == 5

    # Logical cleaning invariants detect inconsistent counts.
    broken_counts = dict(manifest["counts"], clean_rows=manifest["counts"]["clean_rows"] - 1)
    inv = {c["name"]: c for c in export_mod.verify_cleaning(broken_counts)}
    assert inv["counts.clean_rate"]["ok"] is False
    assert inv["counts.duplicates_math"]["ok"] is False

    # Tampered artifact bytes fail digest verification and CLI returns 3.
    daily_json = art / "daily_stats.json"
    original = daily_json.read_bytes()
    daily_json.write_bytes(original + b"\n")
    bad = export_mod.verify_export(art)
    assert bad["valid"] is False
    assert any("manifest.files_match" in issue for issue in bad["issues"])
    proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "mapreduce" / "export_hdfs_batch.py"),
            "--verify",
            "--artifacts",
            str(art),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 3
    assert json.loads((art / "batch_export_verification.json").read_text(encoding="utf-8"))["valid"] is False
    daily_json.write_bytes(original)
    proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "mapreduce" / "export_hdfs_batch.py"),
            "--verify",
            "--artifacts",
            str(art),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


# ---------------------------------------------------------------------------
# V3 peer — benchmark pure helpers and validation artifact
# ---------------------------------------------------------------------------

def test_benchmark_helpers_and_committed_validation(tmp_path):
    benchmark = _artifact("benchmark.json")
    validation = _artifact("benchmark_validation.json")
    assert validation["schema"] == bench_mod.VALIDATION_SCHEMA
    assert validation["valid"] is True
    assert validation["checks_passed"] == validation["checks_total"] == 13
    report = bench_mod.validate_benchmark(benchmark)
    assert report["valid"] is True, report["issues"]
    assert report["checks_passed"] == report["checks_total"] == 13

    status = bench_mod.consistency_status(
        benchmark["checksums"], benchmark["dataset"]["rows"], benchmark["dataset"]["machines"]
    )
    assert status["consistent"] is True
    assert status["full_consistent"] and status["day_consistent"] and status["expected_rows_ok"]
    mismatch = bench_mod.consistency_status(
        benchmark["checksums"], benchmark["dataset"]["rows"] + 1, benchmark["dataset"]["machines"]
    )
    assert mismatch["consistent"] is False
    day_broken = json.loads(json.dumps(benchmark["checksums"]))
    day_broken["parquet"]["day_measures"] += 1
    assert bench_mod.consistency_status(day_broken)["day_consistent"] is False
    assert bench_mod.consistency_status({}, 10, 0)["consistent"] is False

    results = [
        {
            "format": "csv",
            "label": "CSV",
            "storage_bytes": 2000,
            "storage_kb": 2.0,
            "full_scan": {"median_ms": 100.0},
            "filtered_day": {"median_ms": 80.0},
            "filtered_dt": "2026-12-22",
        },
        {
            "format": "parquet",
            "label": "Parquet",
            "storage_bytes": 500,
            "storage_kb": 0.5,
            "full_scan": {"median_ms": 25.0},
            "filtered_day": {"median_ms": 16.0},
            "filtered_dt": "2026-12-22",
        },
    ]
    ratios = bench_mod.compute_speedups(results)
    assert ratios[0]["speedup_full_scan_vs_csv"] == 1.0
    assert ratios[1]["speedup_full_scan_vs_csv"] == 4.0
    assert ratios[1]["speedup_filtered_vs_csv"] == 5.0
    assert ratios[1]["storage_ratio_vs_csv"] == 0.25
    zero = json.loads(json.dumps(results))
    zero[1]["full_scan"]["median_ms"] = 0
    assert bench_mod.compute_speedups(zero)[1]["speedup_full_scan_vs_csv"] == 0.0
    with pytest.raises(ValueError):
        bench_mod.compute_speedups(results, baseline_format="missing")

    checksums = {
        "csv": {"full_measures": 10, "day_measures": 4},
        "parquet": {"full_measures": 10, "day_measures": 4},
        "parquet_partitioned": {"full_measures": 10, "day_measures": 4},
    }
    assembled = bench_mod.assemble_benchmark(
        generated_at="2026-12-23 11:00:00",
        benchmark_seconds=1.25,
        input_path="data/clean",
        total_rows=10,
        machines=2,
        dates=["2026-12-22"],
        filtered_dt="2026-12-22",
        runs=3,
        results=results,
        checksums=checksums,
        notes=["note"],
    )
    assert assembled["schema"] == bench_mod.BENCHMARK_SCHEMA
    assert assembled["consistent_results"] is True
    assert assembled["consistency"]["consistent"] is True
    assert assembled["formats"][1]["speedup_full_scan_vs_csv"] == 4.0
    bad_checksums = json.loads(json.dumps(checksums))
    bad_checksums["parquet"]["full_measures"] = 9
    inconsistent = bench_mod.assemble_benchmark(
        generated_at="2026-12-23 11:00:00",
        benchmark_seconds=1.25,
        input_path="data/clean",
        total_rows=10,
        machines=2,
        dates=["2026-12-22"],
        filtered_dt="2026-12-22",
        runs=3,
        results=results,
        checksums=bad_checksums,
    )
    assert inconsistent["consistent_results"] is False

    # Mutation coverage on the committed benchmark.
    broken = json.loads(json.dumps(benchmark))
    broken["formats"][1]["storage_kb"] = 0
    broken["formats"][0]["full_scan"]["runs_ms"] = [1.0]
    broken["checksums"]["csv"]["full_measures"] += 1
    broken["formats"][2]["speedup_full_scan_vs_csv"] = 99.0
    broken["formats"] = [broken["formats"][0], broken["formats"][1]]
    bad_report = bench_mod.validate_benchmark(broken)
    assert bad_report["valid"] is False
    failed = {c["name"] for c in bad_report["failed"]}
    assert {
        "formats.required",
        "formats.metrics",
        "formats.ratios",
        "checksums.full_measures",
        "consistent_results",
    } <= failed
    assert bench_mod.validate_benchmark(None)["valid"] is False

    # Validation CLI writes benchmark_validation.json and returns 0/3.
    cli_dir = tmp_path / "bench"
    cli_dir.mkdir()
    (cli_dir / "benchmark.json").write_text(json.dumps(benchmark), encoding="utf-8")
    assert bench_mod.main(["--validate-only", "--artifacts", str(cli_dir)]) == 0
    saved = json.loads((cli_dir / "benchmark_validation.json").read_text(encoding="utf-8"))
    assert saved["valid"] is True and saved["checks_passed"] == 13
    bad_bench = json.loads(json.dumps(benchmark))
    bad_bench["consistent_results"] = False
    (cli_dir / "benchmark.json").write_text(json.dumps(bad_bench), encoding="utf-8")
    assert bench_mod.main(["--validate-only", "--artifacts", str(cli_dir)]) == 3
    (cli_dir / "benchmark.json").unlink()
    assert bench_mod.main(["--validate-only", "--artifacts", str(cli_dir)]) == 3


# ---------------------------------------------------------------------------
# V4 peer — offline/streaming feature parity validator and API exposure
# ---------------------------------------------------------------------------

def _parity_raw_rows() -> list[dict]:
    rows = []
    for index in range(6):
        rows.append(
            {
                "machine_id": "M001" if index < 4 else "M002",
                "event_time": f"2026-12-22 10:0{index}:00",
                "temperature": 60.0 + index,
                "vibration": 2.0 + index * 0.1,
                "pression": 5.0 - index * 0.05,
                "panne": 1 if index == 5 else 0,
            }
        )
    return rows


def test_feature_parity_artifact_helpers_and_cli(tmp_path):
    artifact = _artifact("feature_parity.json")
    assert artifact["schema"] == pc.SCHEMA
    assert artifact["valid"] is True
    assert artifact["checks_passed"] == artifact["checks_total"] == 8
    assert artifact["failed"] == [] and artifact["issues"] == []
    assert artifact["contract"]["features"] == ml_features.FEATURE_COLS
    assert artifact["contract"]["feature_count"] == 12
    assert artifact["summary"]["windows"] > 0
    assert artifact["summary"]["machines"] == 12
    assert artifact["summary"]["feature_count"] == 12
    assert artifact["comparison"]["max_abs_diff"] == 0.0
    assert artifact["comparison"]["keys_match"] is True

    parsed, invalid = st.parse_rows(_parity_raw_rows())
    assert invalid == 0
    offline = pc.offline_feature_windows(parsed, window_minutes=30, slide_minutes=1, min_count=2)
    streaming = pc.streaming_feature_windows(parsed, window_minutes=30, slide_minutes=1, min_count=2)
    assert offline and set(offline) == set(streaming)
    comparison = pc.compare_feature_windows(offline, streaming, tolerance=1e-5)
    assert comparison["keys_match"] is True
    assert comparison["features_match"] is True
    assert comparison["max_abs_diff"] == 0.0
    assert comparison["mismatches"] == []

    tampered = {key: dict(value) for key, value in streaming.items()}
    first_key = next(iter(tampered))
    tampered[first_key]["temperature_mean_30m"] += 1.0
    bad_cmp = pc.compare_feature_windows(offline, tampered, tolerance=1e-5)
    assert bad_cmp["features_match"] is False
    assert bad_cmp["max_abs_diff"] >= 1.0
    assert bad_cmp["mismatches"]
    dropped = dict(streaming)
    dropped.pop(next(iter(dropped)))
    missing_cmp = pc.compare_feature_windows(offline, dropped)
    assert missing_cmp["keys_match"] is False
    assert missing_cmp["missing_windows"] == 1

    manifest = _artifact("model_manifest.json")
    report = pc.build_parity_report(
        _parity_raw_rows(),
        manifest=manifest,
        input_label="rows",
        window_minutes=30,
        slide_minutes=1,
        min_count=2,
    )
    assert report["valid"] is True, report["issues"]
    assert report["checks_total"] == 8 and report["checks_passed"] == 8
    no_manifest = pc.build_parity_report(_parity_raw_rows(), manifest=None, min_count=2)
    assert no_manifest["valid"] is False
    assert any("parity.manifest" in issue for issue in no_manifest["issues"])

    out = tmp_path / "parity.json"
    code = pc.main(
        [
            "--input",
            str(ROOT / "data" / "sample" / "raw"),
            "--max-rows",
            "1000",
            "--manifest",
            str(ROOT / "data" / "artifacts" / "model_manifest.json"),
            "--output",
            str(out),
        ]
    )
    assert code == 0
    saved = json.loads(out.read_text(encoding="utf-8"))
    assert saved["valid"] is True and saved["summary"]["windows"] > 0
    bad_out = tmp_path / "parity_bad.json"
    code = pc.main(
        [
            "--input",
            str(ROOT / "data" / "sample" / "raw"),
            "--max-rows",
            "50",
            "--manifest",
            str(tmp_path / "absent_manifest.json"),
            "--output",
            str(bad_out),
        ]
    )
    assert code == 3
    assert json.loads(bad_out.read_text(encoding="utf-8"))["valid"] is False


def test_model_features_api_exposes_parity(tmp_path, monkeypatch):
    (tmp_path / "model_metrics.json").write_text(
        json.dumps(_artifact("model_metrics.json")), encoding="utf-8"
    )
    (tmp_path / "model_manifest.json").write_text(
        json.dumps(_artifact("model_manifest.json")), encoding="utf-8"
    )
    parity = _artifact("feature_parity.json")
    (tmp_path / "feature_parity.json").write_text(json.dumps(parity), encoding="utf-8")

    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)
    res = client.get("/api/model/features")
    assert res.status_code == 200
    body = res.json()
    assert body["available"] is True
    assert body["parity"] == parity
    assert body["parity_available"] is True
    assert body["feature_names"] == ml_features.FEATURE_COLS
    assert body["min_count"] == 5
    assert len(body["feature_columns"]) == 12

    other = tmp_path / "no_parity"
    other.mkdir()
    (other / "model_metrics.json").write_bytes((tmp_path / "model_metrics.json").read_bytes())
    (other / "model_manifest.json").write_bytes((tmp_path / "model_manifest.json").read_bytes())
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", other)
    res = client.get("/api/model/features")
    assert res.status_code == 200
    body = res.json()
    assert body["parity"] == {}
    assert body["parity_available"] is False
    assert body["feature_names"] == ml_features.FEATURE_COLS


# ---------------------------------------------------------------------------
# Runner scripts and importability
# ---------------------------------------------------------------------------

def test_motee_runner_scripts_and_cli_help():
    expectations = {
        "stream_demo.sh": ("STREAM_VALIDATE", "--validate-dir", "LATE_EVERY", "--metadata"),
        "run_streaming.sh": (
            "WATERMARK",
            "ALERT_WINDOW",
            "ALERT_SLIDE",
            "FEATURE_WINDOW",
            "FEATURE_SLIDE",
            "MIN_PREDICTION_COUNT",
            "SPARK_LOG_LEVEL",
            "PYTHONUNBUFFERED",
            "--min-prediction-count",
            "MODEL_MANIFEST",
        ),
        "run_benchmark.sh": ("BENCH_VALIDATE_ONLY", "BENCH_LOG_LEVEL", "--validate-only"),
        "export_batch_artifacts.sh": ("ARTIFACTS_DIR", "EXPORT_VERIFY_ONLY", "--verify"),
        "setup_hbase.sh": ("streaming/hbase_setup.py", "--host", "--port"),
    }
    for name, needles in expectations.items():
        path = ROOT / "deploy" / "scripts" / name
        assert path.is_file(), name
        assert os.access(path, os.X_OK), name
        text = path.read_text(encoding="utf-8")
        for needle in needles:
            assert needle in text, (name, needle)

    proc = subprocess.run(
        [sys.executable, str(ROOT / "streaming" / "spark_streaming.py"), "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    for flag in (
        "--manifest",
        "--prediction-threshold",
        "--min-prediction-count",
        "--watermark",
        "--alert-window",
        "--feature-window",
    ):
        assert flag in proc.stdout

    proc = subprocess.run(
        [sys.executable, str(ROOT / "warehouse" / "benchmark.py"), "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "--validate-only" in proc.stdout

    proc = subprocess.run(
        [sys.executable, str(ROOT / "generator" / "stream.py"), "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "--validate-dir" in proc.stdout
