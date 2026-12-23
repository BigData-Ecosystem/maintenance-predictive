"""Tests for Insaf's V1 Data Platform slice and its peer slices.

Covers contracts/ingest manifests, HDFS upload orchestration, pipeline
orchestration, warehouse validation, HBase/Thrift persistence helpers, ML
summary helpers and the ingest/quality API endpoints.
"""
from __future__ import annotations

import copy
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "streaming"))
sys.path.insert(0, str(ROOT / "backend"))

from tools import contracts, ingest, pipeline  # noqa: E402
from warehouse import validate as warehouse_validate  # noqa: E402


class Proc:
    def __init__(self, returncode: int = 0, stdout: bytes | str = b"", stderr: str = ""):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


class FakeDockerRunner:
    """Simulates docker exec/cp for upload tests (stat size + cat content)."""

    def __init__(self, payload: bytes):
        self.payload = payload
        self.calls: list[list[str]] = []

    def __call__(self, cmd, **kwargs):
        self.calls.append([str(c) for c in cmd])
        joined = " ".join(str(c) for c in cmd)
        if "hdfs dfs -stat" in joined:
            return Proc(0, stdout=str(len(self.payload)).encode())
        if "hdfs dfs -cat" in joined:
            return Proc(0, stdout=self.payload)
        return Proc(0, stdout=b"")


# ---------------------------------------------------------------------------
# Contracts
# ---------------------------------------------------------------------------

def test_validate_row_accepts_contract_and_rejects_out_of_bounds():
    row = {
        "machine_id": "M001",
        "event_time": "2026-12-23 10:00:00",
        "temperature": 60.5,
        "vibration": 2.2,
        "pression": 5.0,
        "panne": 0,
    }
    clean, issues = contracts.validate_row(row)
    assert issues == []
    assert clean is not None
    assert clean["temperature"] == 60.5 and clean["panne"] == 0

    bad = dict(row, machine_id="bad-id", temperature=500.0, panne=2, event_time="not-a-date")
    clean, issues = contracts.validate_row(bad)
    assert clean is None
    assert any("machine_id" in i for i in issues)
    assert any("temperature" in i for i in issues)
    assert any("panne" in i for i in issues)
    assert any("event_time" in i for i in issues)

    missing, issues = contracts.validate_row({"machine_id": "M001"})
    assert missing is None and issues


def test_expected_rows_and_fingerprint_csv(tmp_path):
    assert contracts.expected_raw_rows(200, 7, 10) == 12_096_000
    with pytest.raises(contracts.ContractError):
        contracts.expected_raw_rows(0, 7, 10)

    path = tmp_path / "raw_01.csv"
    path.write_text(
        "machine_id,event_time,temperature,vibration,pression,panne\n"
        "M001,2026-12-23 10:00:00,60.0,2.0,5.0,0\n"
        "M001,2026-12-23 10:01:00,500.0,2.0,5.0,0\n"
        "M002,2026-12-23 10:00:00,90.0,8.0,2.5,1\n",
        encoding="utf-8",
    )
    fp = contracts.fingerprint_csv(path)
    assert fp["rows"] == 3
    assert fp["valid_rows"] == 2
    assert fp["invalid_rows"] == 1
    assert fp["failure_rows"] == 1
    assert fp["machines"] == 2
    assert fp["dates"] == ["2026-12-23"]
    assert len(fp["sha256"]) == 64


def test_manifest_shape_and_artifact_contracts(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "raw_01.csv").write_text(
        "machine_id,event_time,temperature,vibration,pression,panne\n"
        "M001,2026-12-23 10:00:00,60.0,2.0,5.0,0\n",
        encoding="utf-8",
    )
    manifest = ingest.prepare_manifest(raw, expected={"machines": 1, "days": 1, "interval_seconds": 10})
    assert contracts.validate_manifest_shape(manifest) == []
    assert manifest["contract"]["expected_base_rows"] == 8640
    assert manifest["contract"]["rows_at_least_expected"] is False

    broken = copy.deepcopy(manifest)
    broken["summary"]["rows"] += 1
    broken["files"][0]["sha256"] = "abc"
    issues = contracts.validate_manifest_shape(broken)
    assert any("rows" in i for i in issues)
    assert any("sha256" in i for i in issues)

    issues = contracts.validate_artifact("cleaning_summary.json", {
        "raw_rows": 1, "valid_rows": 1, "clean_rows": 1, "duplicates_removed": 0,
    })
    assert issues == []
    issues = contracts.validate_artifact("cleaning_summary.json", {"raw_rows": 1})
    assert len(issues) == 3

    out = tmp_path / "nested" / "summary.json"
    contracts.write_json_atomic(out, {"a": 1})
    assert json.loads(out.read_text(encoding="utf-8")) == {"a": 1}


# ---------------------------------------------------------------------------
# Ingest / HDFS
# ---------------------------------------------------------------------------

def test_verify_local_detects_manifest_match_and_mismatch(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    csv_path = raw / "raw_01.csv"
    csv_path.write_text(
        "machine_id,event_time,temperature,vibration,pression,panne\n"
        "M001,2026-12-23 10:00:00,60.0,2.0,5.0,0\n",
        encoding="utf-8",
    )
    manifest = ingest.prepare_manifest(raw)
    report = ingest.verify_local(manifest, raw)
    assert report["ok"] is True
    assert report["checks"][0]["actual_sha256"] == manifest["files"][0]["sha256"]

    csv_path.write_text(csv_path.read_text(encoding="utf-8") + "M001,2026-12-23 10:01:00,61.0,2.0,5.0,0\n", encoding="utf-8")
    assert ingest.verify_local(manifest, raw)["ok"] is False


def test_upload_to_hdfs_uses_staging_atomic_mv_and_remote_verification(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    payload = (
        "machine_id,event_time,temperature,vibration,pression,panne\n"
        "M001,2026-12-23 10:00:00,60.0,2.0,5.0,0\n"
    ).encode("utf-8")
    (raw / "raw_01.csv").write_bytes(payload)
    manifest = ingest.prepare_manifest(raw)
    runner = FakeDockerRunner(payload)
    report = ingest.upload_to_hdfs(raw, "/projet/raw", "mp-namenode", manifest=manifest, runner=runner)
    assert report["ok"] is True
    assert report["summary"] == {"files": 1, "bytes": len(payload), "rows": 1}
    assert report["files"][0]["verified"] is True
    joined = "\n".join(" ".join(call) for call in runner.calls)
    assert "docker cp" in joined
    assert "/projet/raw/.raw_01.csv.tmp" in joined
    assert "hdfs dfs -mv -f" in joined
    assert "/projet/raw/raw_01.csv" in joined
    assert "hdfs dfs -stat" in joined and "hdfs dfs -cat" in joined


def test_upload_to_hdfs_fails_when_remote_verification_mismatches(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    payload = (
        "machine_id,event_time,temperature,vibration,pression,panne\n"
        "M001,2026-12-23 10:00:00,60.0,2.0,5.0,0\n"
    ).encode("utf-8")
    (raw / "raw_01.csv").write_bytes(payload)
    manifest = ingest.prepare_manifest(raw)
    runner = FakeDockerRunner(b"corrupted")
    with pytest.raises(RuntimeError, match="verification failed"):
        ingest.upload_to_hdfs(raw, "/projet/raw", "mp-namenode", manifest=manifest, runner=runner)


def test_run_retries_and_cli_manifest_verify(tmp_path, capsys):
    attempts = {"n": 0}

    def flaky(cmd, **kwargs):
        attempts["n"] += 1
        return Proc(0) if attempts["n"] >= 2 else Proc(1, stderr="temporary")

    proc = ingest._run(["echo"], runner=flaky, retries=2)
    assert proc.returncode == 0 and attempts["n"] == 2

    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "raw_01.csv").write_text(
        "machine_id,event_time,temperature,vibration,pression,panne\n"
        "M001,2026-12-23 10:00:00,60.0,2.0,5.0,0\n",
        encoding="utf-8",
    )
    manifest_path = tmp_path / "manifest.json"
    assert ingest.main(["manifest", "--raw-dir", str(raw), "--manifest", str(manifest_path)]) == 0
    capsys.readouterr()
    assert manifest_path.exists()
    assert ingest.main(["verify", "--raw-dir", str(raw), "--manifest", str(manifest_path)]) == 0
    capsys.readouterr()
    (raw / "raw_01.csv").write_text("changed\n", encoding="utf-8")
    assert ingest.main(["verify", "--raw-dir", str(raw), "--manifest", str(manifest_path)]) == 3


def test_push_stream_once_moves_sent_files(tmp_path):
    stream_dir = tmp_path / "stream"
    stream_dir.mkdir()
    payload = b"machine_id,event_time,temperature,vibration,pression,panne\nM001,2026-12-23 10:00:00,60,2,5,0\n"
    (stream_dir / "stream_0001.csv").write_bytes(payload)
    sent_dir = tmp_path / "sent"
    runner = FakeDockerRunner(payload)
    report = ingest.push_stream_once(
        stream_dir, hdfs_dir="/projet/stream", container="mp-namenode",
        sent_dir=sent_dir, runner=runner,
    )
    assert report["ok"] is True and report["count"] == 1
    assert not (stream_dir / "stream_0001.csv").exists()
    assert (sent_dir / "stream_0001.csv").read_bytes() == payload


# ---------------------------------------------------------------------------
# Pipeline orchestrator
# ---------------------------------------------------------------------------

def test_build_plan_resolves_dependencies_and_preconditions():
    plan = pipeline.build_plan(["benchmark"], with_deps=True)
    assert [p["name"] for p in plan] == ["sample", "ingest", "pig", "warehouse", "benchmark"]
    assert plan[-1]["depends_on"] == ["warehouse"]
    full = pipeline.build_plan()
    assert [p["name"] for p in full] == pipeline.DEFAULT_ORDER
    with pytest.raises(KeyError):
        pipeline.resolve_stage("does-not-exist")


def test_run_stage_success_contract_failure_retry_and_precondition(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "in.txt").write_text("data", encoding="utf-8")

    def ok_runner(cmd, **kwargs):
        (tmp_path / "out.json").write_text("{}", encoding="utf-8")
        return Proc(0)

    stage = pipeline.Stage(
        "demo", "Demo", ["echo", "ok"],
        requires=("in.txt",), artifacts=("out.json",),
    )
    result = pipeline.run_stage(stage, runner=ok_runner)
    assert result.status == "ok" and result.exit_code == pipeline.EXIT_OK

    missing = pipeline.Stage("missing", "Missing", ["true"], requires=("absent.txt",))
    failed_pre = pipeline.run_stage(missing, runner=ok_runner)
    assert failed_pre.status == "precondition_failed"
    assert failed_pre.exit_code == pipeline.EXIT_PRECONDITION

    contract_stage = pipeline.Stage(
        "contract", "Contract", ["true"], artifacts=("cleaning_summary.json",),
    )
    def bad_contract_runner(cmd, **kwargs):
        (tmp_path / "cleaning_summary.json").write_text("{}", encoding="utf-8")
        return Proc(0)
    failed_contract = pipeline.run_stage(contract_stage, runner=bad_contract_runner)
    assert failed_contract.status == "artifact_failed"
    assert failed_contract.exit_code == pipeline.EXIT_ARTIFACT
    assert "contract_issues" in failed_contract.detail or "contrats" in failed_contract.detail

    (tmp_path / "out.json").unlink()
    attempts = {"n": 0}
    def flaky_runner(cmd, **kwargs):
        attempts["n"] += 1
        if attempts["n"] == 1:
            return Proc(1, stderr="transient")
        (tmp_path / "out.json").write_text("{}", encoding="utf-8")
        return Proc(0)
    retried = pipeline.run_stage(stage, runner=flaky_runner, retries=2)
    assert retried.status == "ok" and retried.attempts == 2

    dry = pipeline.run_stage(stage, runner=flaky_runner, dry_run=True)
    assert dry.status == "dry_run"


def test_run_pipeline_unknown_stage_and_cli_plan(capsys):
    report = pipeline.run_pipeline(["unknown-stage", "benchmark"])
    assert report["ok"] is False
    assert report["exit_code"] == pipeline.EXIT_USAGE
    assert report["stages"][0]["status"] == "usage_error"
    assert report["stages"][1]["status"] == "skipped"
    assert pipeline.main(["plan", "--stages", "pig"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["stages"][0]["name"] == "pig"
    assert pipeline.main(["check", "does-not-exist"]) == pipeline.EXIT_USAGE


# ---------------------------------------------------------------------------
# Warehouse validation
# ---------------------------------------------------------------------------

def test_parse_hive_ddl_and_validate_committed_warehouse_artifacts():
    ddl_text = (ROOT / "warehouse" / "hive_ddl.sql").read_text(encoding="utf-8")
    ddl = warehouse_validate.parse_hive_ddl(ddl_text)
    assert {"clean_csv_ext", "clean_parquet", "machine_daily"} <= set(ddl)
    assert ddl["clean_parquet"]["partitioned_by"] == ["dt"]
    assert ddl["clean_parquet"]["all_columns"] == [
        "machine_id", "event_time", "temperature", "vibration", "pression", "panne", "dt",
    ]
    assert ddl["machine_daily"]["columns"] == warehouse_validate.CONTRACT_COLUMNS["machine_daily"]

    artifacts = ROOT / "data" / "artifacts"
    summary = json.loads((artifacts / "warehouse_summary.json").read_text(encoding="utf-8"))
    queries = json.loads((artifacts / "queries_results.json").read_text(encoding="utf-8"))
    benchmark = json.loads((artifacts / "benchmark.json").read_text(encoding="utf-8"))
    report = warehouse_validate.validate_warehouse(
        summary, queries, benchmark=benchmark, ddl_text=ddl_text, warehouse_dir=None,
    )
    assert report["valid"] is True
    assert report["checks_passed"] == report["checks_total"]


def test_warehouse_validation_detects_inconsistent_counts_and_missing_queries():
    artifacts = ROOT / "data" / "artifacts"
    summary = json.loads((artifacts / "warehouse_summary.json").read_text(encoding="utf-8"))
    queries = json.loads((artifacts / "queries_results.json").read_text(encoding="utf-8"))
    ddl_text = (ROOT / "warehouse" / "hive_ddl.sql").read_text(encoding="utf-8")

    broken = copy.deepcopy(summary)
    broken["totals"]["measures"] = int(broken["totals"]["measures"]) + 5
    report = warehouse_validate.validate_warehouse(broken, queries, ddl_text=ddl_text)
    assert report["valid"] is False
    failed = {c["name"] for c in report["failed"]}
    assert "partitions.sum_equals_measures" in failed
    assert "clean_parquet.rows_equal_measures" in failed

    missing = warehouse_validate.validate_warehouse(summary, None, ddl_text=ddl_text)
    assert missing["valid"] is False
    assert any(c["name"] == "queries.present" for c in missing["failed"])

    empty = warehouse_validate.validate_warehouse(None, None)
    assert empty["valid"] is False


def test_warehouse_validate_cli(tmp_path):
    out = tmp_path / "warehouse_validation.json"
    code = warehouse_validate.main([
        "--artifacts", str(ROOT / "data" / "artifacts"),
        "--ddl", str(ROOT / "warehouse" / "hive_ddl.sql"),
        "--output", str(out), "--no-disk",
    ])
    assert code == 0
    payload = json.loads(out.read_text(encoding="utf-8"))
    assert payload["valid"] is True


# ---------------------------------------------------------------------------
# HBase setup / Thrift persistence
# ---------------------------------------------------------------------------

class FakeBatch:
    def __init__(self, table):
        self.table = table

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def put(self, key: bytes, data: dict):
        self.table.puts.append((key, data))


class FakeTable:
    def __init__(self, name: str, rows: int = 2):
        self.name = name
        self.rows = rows
        self.puts: list[tuple[bytes, dict]] = []

    def batch(self, batch_size: int = 50):
        return FakeBatch(self)

    def scan(self, limit: int = 5):
        return iter(range(min(limit, self.rows)))


class FakeHBaseConnection:
    def __init__(self, existing=None, fail: bool = False):
        self.existing = list(existing or [])
        self.created: list[str] = []
        self.tables_map: dict[str, FakeTable] = {}
        self.opened = False
        self.closed = False
        self.fail = fail

    def open(self):
        if self.fail:
            raise RuntimeError("thrift unavailable")
        self.opened = True

    def close(self):
        self.closed = True

    def tables(self):
        return list(self.existing)

    def create_table(self, name, families):
        self.created.append(name)
        self.existing.append(name)

    def table(self, name):
        return self.tables_map.setdefault(name, FakeTable(name))


def test_ensure_tables_creates_missing_and_setup_uses_factory():
    import hbase_setup

    conn = FakeHBaseConnection(existing=[b"machine_state"])
    result = hbase_setup.ensure_tables(conn)
    assert result["created"] == ["alerts", "predictions"]
    assert set(result["present"]) == {"machine_state", "alerts", "predictions"}
    assert conn.created == ["alerts", "predictions"]

    with pytest.raises(KeyError):
        hbase_setup.ensure_tables(conn, desired=["unknown_table"])

    conn2 = FakeHBaseConnection()
    seen = {}

    def factory(host, port, timeout):
        seen.update(host=host, port=port, timeout=timeout)
        return conn2

    report = hbase_setup.setup_hbase("localhost", 19090, list_tables=True, connection_factory=factory)
    assert report["created"] == sorted(["machine_state", "alerts", "predictions"])
    assert report["preview"]["alerts"] == 2
    assert seen == {"host": "localhost", "port": 19090, "timeout": 5000}
    assert conn2.opened is True and conn2.closed is True


def test_write_hbase_rows_persists_encoded_payloads_via_factory():
    import hbase_writer as hw

    conn = FakeHBaseConnection()
    ok = hw.write_hbase_rows(
        "hbase", 9090, "alerts",
        [("M001#1", {"machine_id": "M001", "avg_temperature": 91.23456, "severity": "critique", "empty": None})],
        connection_factory=lambda host, port, timeout: conn,
    )
    assert ok is True
    table = conn.tables_map["alerts"]
    key, payload = table.puts[0]
    assert key == b"M001#1"
    assert payload[b"cf:avg_temperature"] == b"91.2346"
    assert b"cf:empty" not in payload
    assert conn.closed is True

    failing = FakeHBaseConnection(fail=True)
    assert hw.write_hbase_rows(
        "hbase", 9090, "alerts", [("k", {"a": 1})],
        connection_factory=lambda host, port, timeout: failing,
    ) is False


def test_persist_stream_batch_writes_hbase_and_json_fallbacks(tmp_path):
    import hbase_writer as hw

    conn = FakeHBaseConnection()
    result = hw.persist_stream_batch(
        str(tmp_path),
        alerts=[{
            "key": "M001#1", "machine_id": "M001", "window_start": "2026-12-23 10:00:00",
            "window_end": "2026-12-23 10:05:00", "severity": "critique",
            "message": "Température élevée", "avg_temperature": 95.0,
        }],
        states=[{
            "machine_id": "M001", "event_time": "2026-12-23 10:05:00",
            "temperature": 96.0, "vibration": 8.4, "pression": 2.6, "panne": 1,
        }],
        predictions=[{
            "key": "M001#2", "machine_id": "M001", "window_start": "2026-12-23 09:35:00",
            "window_end": "2026-12-23 10:05:00", "probability": 0.91, "prediction": 1,
            "risk_level": "élevé", "count": 180,
        }],
        connection_factory=lambda host, port, timeout: conn,
        hbase_host="hbase", hbase_port=9090,
    )
    assert result["ok"] is True
    assert {k: v["hbase"] for k, v in result.items() if k != "ok"} == {
        "alerts": True, "state": True, "predictions": True,
    }
    assert len(conn.tables_map["alerts"].puts) == 1
    assert len(conn.tables_map["machine_state"].puts) == 1
    assert len(conn.tables_map["predictions"].puts) == 1
    assert (tmp_path / "alerts.json").exists()
    assert (tmp_path / "live_state.json").exists()
    assert (tmp_path / "stream_predictions.json").exists()
    assert (tmp_path / "alerts_summary.json").exists()

    # HBase outage must not lose JSON fallback artifacts
    fallback_dir = tmp_path / "fallback"
    def broken_factory(*args, **kwargs):
        raise OSError("no thrift")
    fallback = hw.persist_stream_batch(
        str(fallback_dir),
        alerts=[{"key": "M002#1", "machine_id": "M002", "window_end": "2026-12-23 10:05:00", "severity": "avertissement"}],
        connection_factory=broken_factory,
    )
    assert fallback["ok"] is False
    assert fallback["alerts"]["hbase"] is False
    assert (fallback_dir / "alerts.json").exists()


# ---------------------------------------------------------------------------
# ML summary helpers + API
# ---------------------------------------------------------------------------

def test_postprocess_summary_helpers():
    import importlib.util

    spec = importlib.util.spec_from_file_location("ml_postprocess_again", ROOT / "ml" / "postprocess.py")
    pp = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(pp)

    rows = [
        {"machine_id": "M006", "probability": 0.98, "prediction": 1, "actual_label": 1, "risk_level": "élevé", "window_end": "2026-12-23 18:30:00"},
        {"machine_id": "M006", "probability": 0.55, "prediction": 1, "actual_label": 0, "risk_level": "moyen", "window_end": "2026-12-23 18:31:00"},
        {"machine_id": "M002", "probability": 0.10, "prediction": 0, "actual_label": 0, "risk_level": "faible", "window_end": "2026-12-23 18:28:00"},
        {"machine_id": "M003", "probability": 0.30, "prediction": 0, "actual_label": 1, "risk_level": "faible", "window_end": "2026-12-23 18:29:00"},
    ]
    bands = pp.probability_bands(rows)
    assert sum(b["count"] for b in bands) == 4
    assert bands[-1]["positive_predictions"] == 1
    by_machine = pp.summarize_by_machine(rows)
    assert by_machine[0]["machine_id"] == "M006"
    assert by_machine[0]["max_probability"] == 0.98
    assert by_machine[0]["latest_window_end"] == "2026-12-23 18:31:00"
    curve = pp.alert_threshold_table(rows)
    assert [c["threshold"] for c in curve] == [0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9]
    at_05 = next(c for c in curve if c["threshold"] == 0.5)
    assert at_05["tp"] == 1 and at_05["fp"] == 1 and at_05["fn"] == 1 and at_05["flagged"] == 2
    assert pp.alert_threshold_table([]) == []


def test_ingest_and_quality_api_endpoints(tmp_path, monkeypatch):
    manifest = {
        "schema": contracts.SCHEMA,
        "hdfs_dir": "/projet/raw",
        "pattern": "raw_*.csv",
        "files": [{
            "name": "raw_01.csv", "bytes": 123, "rows": 10, "valid_rows": 9,
            "invalid_rows": 1, "failure_rows": 2, "machines": 3, "dates": ["2026-12-23"],
            "sha256": "a" * 64, "target": "/projet/raw/raw_01.csv",
            "staged_target": "/projet/raw/.raw_01.csv.tmp",
        }],
        "summary": {"files": 1, "bytes": 123, "rows": 10, "valid_rows": 9, "invalid_rows": 1, "failure_rows": 2, "machines": 3},
        "contract": {"expected_base_rows": 5, "observed_rows": 10, "rows_at_least_expected": True},
        "upload": {"ok": True, "finished_at": "2026-12-23 10:00:00"},
    }
    (tmp_path / "ingest_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    (tmp_path / "quality_audit.json").write_text(json.dumps({"valid": True}), encoding="utf-8")
    (tmp_path / "warehouse_validation.json").write_text(json.dumps({"valid": True}), encoding="utf-8")

    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)
    res = client.get("/api/ingest/manifest")
    assert res.status_code == 200
    body = res.json()
    assert body["available"] is True and body["valid"] is True and body["issues"] == []
    assert body["manifest"]["hdfs_dir"] == "/projet/raw"

    res = client.get("/api/ingest/summary")
    assert res.status_code == 200
    s = res.json()
    assert s["files"] == 1 and s["summary"]["rows"] == 10
    assert s["file_list"][0]["sha256"] == "a" * 64
    assert s["contract"]["rows_at_least_expected"] is True

    res = client.get("/api/ingest/status")
    assert res.status_code == 200
    st = res.json()
    assert st["ready"] is True and st["rows"] == 10 and st["uploaded"]["ok"] is True

    res = client.get("/api/quality")
    assert res.status_code == 200
    assert res.json()["audit"] == {"valid": True}
    assert res.json()["warehouse_validation"] == {"valid": True}

    (tmp_path / "ingest_manifest.json").unlink()
    res = client.get("/api/ingest/status")
    assert res.status_code == 200
    assert res.json()["available"] is False and res.json()["ready"] is False


def test_ingest_api_flags_invalid_manifest(tmp_path, monkeypatch):
    (tmp_path / "ingest_manifest.json").write_text(json.dumps({
        "schema": ["wrong"], "hdfs_dir": "/projet/raw", "files": [], "summary": {},
    }), encoding="utf-8")
    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)
    res = client.get("/api/ingest/summary")
    assert res.status_code == 200
    body = res.json()
    assert body["available"] is True and body["valid"] is False
    assert any("schema" in issue for issue in body["issues"])


def test_predictions_summary_endpoint_exposes_risk_analysis(tmp_path, monkeypatch):
    predictions = [
        {"machine_id": "M006", "window_start": "2026-12-23 18:00:00", "window_end": "2026-12-23 18:30:00", "probability": 0.93, "prediction": 1, "actual_label": 1, "risk_level": "élevé", "count": 30},
        {"machine_id": "M002", "window_start": "2026-12-23 17:00:00", "window_end": "2026-12-23 17:30:00", "probability": 0.45, "prediction": 0, "actual_label": 0, "risk_level": "moyen", "count": 30},
    ]
    (tmp_path / "predictions.json").write_text(json.dumps(predictions), encoding="utf-8")
    (tmp_path / "model_metrics.json").write_text(json.dumps({
        "model": "RandomForestClassifier (Spark MLlib)", "metrics": {"accuracy": 0.9},
    }), encoding="utf-8")
    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)
    res = client.get("/api/predictions/summary")
    assert res.status_code == 200
    body = res.json()
    assert body["available"] is True
    assert sum(b["count"] for b in body["risk_bands"]) == 2
    assert len(body["threshold_curve"]) == 7
    assert body["machine_risk"][0]["machine_id"] == "M006"
    assert body["machine_risk"][0]["max_probability"] == 0.93
