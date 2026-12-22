"""Tests for the warehouse package (SQL parsing, artifacts, plots, API)."""
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "warehouse"))
sys.path.insert(0, str(ROOT / "backend"))

from common import format_bytes, json_safe_value, parse_sql_queries  # noqa: E402


def test_parse_sql_queries_reads_named_queries():
    sql_text = (ROOT / "warehouse" / "queries.sql").read_text(encoding="utf-8")
    queries = parse_sql_queries(sql_text)
    names = [q["name"] for q in queries]
    assert names == [
        "daily_overview",
        "threshold_exceedance",
        "machine_risk_ranking",
        "hourly_failure_profile",
        "sensor_correlations",
        "machine_daily_failures",
    ]
    assert len(set(names)) == len(names)
    for q in queries:
        assert q["title"] and q["description"]
        assert q["sql"].upper().startswith("SELECT")
        assert "@name" not in q["sql"]
        assert ";" not in q["sql"]
    assert "clean_parquet" in queries[0]["sql"]
    assert "machine_daily" in queries[-1]["sql"]


def test_parse_sql_queries_defaults_and_empty():
    assert parse_sql_queries("") == []
    queries = parse_sql_queries("SELECT 1;\n-- comment only;\nSELECT 2 AS x")
    assert len(queries) == 2
    assert queries[0]["name"] == "query_1"
    assert queries[1]["name"] == "query_3"
    assert queries[0]["sql"] == "SELECT 1"


def test_common_helpers():
    assert format_bytes(512) == "512 o"
    assert format_bytes(2048) == "2.0 Ko"
    assert format_bytes(5 * 1024 * 1024) == "5.0 Mo"
    import datetime as dt

    assert json_safe_value(dt.date(2026, 12, 22)) == "2026-12-22 00:00:00"
    assert json_safe_value(1.23456) == 1.2346
    assert json_safe_value(None) is None


def test_committed_warehouse_artifacts_are_consistent():
    artifacts = ROOT / "data" / "artifacts"
    summary = json.loads((artifacts / "warehouse_summary.json").read_text(encoding="utf-8"))
    queries_doc = json.loads((artifacts / "queries_results.json").read_text(encoding="utf-8"))
    benchmark = json.loads((artifacts / "benchmark.json").read_text(encoding="utf-8"))

    totals = summary["totals"]
    assert totals["measures"] > 0
    assert totals["partitions"] == len(summary["partitions"]) == totals["days"]
    assert sum(p["measures"] for p in summary["partitions"]) == totals["measures"]
    table_names = {t["name"] for t in summary["tables"]}
    assert table_names == {"clean_parquet", "machine_daily"}
    clean_parquet = next(t for t in summary["tables"] if t["name"] == "clean_parquet")
    assert clean_parquet["rows"] == totals["measures"]
    assert clean_parquet["partitioned_by"] == "dt"
    assert summary["storage"]["compression_ratio_parquet_vs_csv"] > 1
    assert summary["hive_database"] == "maintenance"
    assert (ROOT / summary["hive_ddl"]).exists()

    queries = queries_doc["queries"]
    assert [q["name"] for q in queries] == [q["name"] for q in summary["queries"]]
    assert queries_doc["source_rows"] == totals["measures"]
    for q in queries:
        assert q["row_count"] == len(q["rows"])
        assert all(len(row) == len(q["columns"]) for row in q["rows"])
        assert q["sql"]
    daily = next(q for q in queries if q["name"] == "daily_overview")
    assert len(daily["rows"]) == totals["days"]
    assert sum(row[1] for row in daily["rows"]) == totals["measures"]

    formats = benchmark["formats"]
    assert [f["format"] for f in formats] == ["csv", "parquet", "parquet_partitioned"]
    assert benchmark["consistent_results"] is True
    assert benchmark["dataset"]["rows"] == totals["measures"]
    assert all(c["full_measures"] == totals["measures"] for c in benchmark["checksums"].values())
    for f in formats:
        assert f["storage_bytes"] > 0 and f["storage_kb"] > 0
        assert f["full_scan"]["median_ms"] > 0 and f["filtered_day"]["median_ms"] > 0
        assert len(f["full_scan"]["runs_ms"]) == benchmark["runs"]
        assert f["speedup_full_scan_vs_csv"] > 0

    plots_dir = artifacts / "plots"
    meta = json.loads((plots_dir / "plots_meta.json").read_text(encoding="utf-8"))
    assert len(meta["files"]) >= 4
    for name in (
        "daily_activity.png",
        "threshold_exceedance.png",
        "hourly_failure_profile.png",
        "benchmark_latency.png",
        "benchmark_storage.png",
    ):
        data = (plots_dir / name).read_bytes()
        assert data[:8] == b"\x89PNG\r\n\x1a\n"
        assert len(data) > 1000


def test_plot_script_regenerates_figures(tmp_path):
    out = tmp_path / "plots"
    res = subprocess.run(
        [
            sys.executable,
            str(ROOT / "warehouse" / "plot_results.py"),
            "--artifacts",
            str(ROOT / "data" / "artifacts"),
            "--output-dir",
            str(out),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    generated = sorted(p.name for p in out.glob("*.png"))
    assert generated == [
        "benchmark_latency.png",
        "benchmark_storage.png",
        "daily_activity.png",
        "hourly_failure_profile.png",
        "threshold_exceedance.png",
    ]
    assert (out / "plots_meta.json").exists()


def _write_fixture_artifacts(base: Path):
    (base / "plots").mkdir(parents=True, exist_ok=True)
    (base / "warehouse_summary.json").write_text(
        json.dumps(
            {
                "generated_at": "2026-12-22 17:44:00",
                "hive_ddl": "warehouse/hive_ddl.sql",
                "hive_database": "maintenance",
                "totals": {"measures": 100, "machines": 2, "days": 1, "failure_measures": 5, "partitions": 1},
                "partitions": [{"dt": "2026-12-22", "measures": 100}],
                "tables": [{"name": "clean_parquet", "format": "Parquet", "layout": "partitionné par dt", "rows": 100, "size_bytes": 2048}],
                "storage": {"clean_csv_bytes": 8192, "clean_parquet_bytes": 2048, "compression_ratio_parquet_vs_csv": 4.0},
                "queries": [{"name": "daily_overview", "title": "Vue quotidienne", "rows": 1, "elapsed_ms": 12.0}],
            }
        ),
        encoding="utf-8",
    )
    (base / "queries_results.json").write_text(
        json.dumps(
            {
                "available": True,
                "generated_at": "2026-12-22 17:44:00",
                "source_rows": 100,
                "queries": [
                    {
                        "name": "daily_overview",
                        "title": "Vue quotidienne",
                        "description": "desc",
                        "columns": ["dt", "measures"],
                        "rows": [["2026-12-22", 100]],
                        "row_count": 1,
                        "returned_rows": 1,
                        "elapsed_ms": 12.0,
                        "sql": "SELECT dt, COUNT(*) AS measures FROM clean_parquet GROUP BY dt",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    (base / "benchmark.json").write_text(
        json.dumps(
            {
                "generated_at": "2026-12-22 17:44:00",
                "dataset": {"rows": 100, "machines": 2, "filtered_dt": "2026-12-22"},
                "runs": 3,
                "consistent_results": True,
                "checksums": {"csv": {"full_measures": 100}},
                "formats": [
                    {
                        "format": "csv",
                        "label": "CSV brut",
                        "storage_kb": 8.0,
                        "full_scan": {"median_ms": 20.0, "runs_ms": [19.0, 20.0, 21.0]},
                        "filtered_day": {"median_ms": 15.0, "runs_ms": [14.0, 15.0, 16.0]},
                        "speedup_full_scan_vs_csv": 1.0,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    png = b"\x89PNG\r\n\x1a\n" + b"0" * 32
    (base / "plots" / "daily_activity.png").write_bytes(png)
    (base / "plots" / "plots_meta.json").write_text(
        json.dumps({"files": [{"name": "daily_activity.png", "title": "Activité quotidienne"}]}),
        encoding="utf-8",
    )


def test_warehouse_api_endpoints(tmp_path, monkeypatch):
    _write_fixture_artifacts(tmp_path)

    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)

    res = client.get("/api/warehouse/summary")
    assert res.status_code == 200
    s = res.json()
    assert s["available"] is True
    assert s["totals"]["measures"] == 100
    assert s["tables"][0]["name"] == "clean_parquet"

    res = client.get("/api/warehouse")
    assert res.status_code == 200
    assert res.json()["available"] is True

    res = client.get("/api/warehouse/queries")
    assert res.status_code == 200
    q = res.json()
    assert q["available"] is True
    assert q["total"] == 1
    assert q["names"] == ["daily_overview"]
    assert q["queries"][0]["rows"] == [["2026-12-22", 100]]

    res = client.get("/api/warehouse/queries?name=daily_overview")
    assert res.status_code == 200
    assert res.json()["total"] == 1

    res = client.get("/api/warehouse/queries?name=unknown")
    assert res.status_code == 200
    assert res.json()["total"] == 0

    res = client.get("/api/warehouse/benchmark")
    assert res.status_code == 200
    b = res.json()
    assert b["available"] is True
    assert b["formats"][0]["format"] == "csv"

    res = client.get("/api/warehouse/plots")
    assert res.status_code == 200
    p = res.json()
    assert p["available"] is True
    assert p["total"] == 1
    assert p["plots"][0]["name"] == "daily_activity.png"
    assert p["plots"][0]["title"] == "Activité quotidienne"
    assert p["plots"][0]["url"] == "/api/warehouse/plots/daily_activity.png"

    res = client.get("/api/warehouse/plots/daily_activity.png")
    assert res.status_code == 200
    assert res.headers["content-type"] == "image/png"
    assert res.content.startswith(b"\x89PNG")

    assert client.get("/api/warehouse/plots/missing.png").status_code == 404
    assert client.get("/api/warehouse/plots/a..png").status_code == 404


def test_warehouse_api_empty_artifacts(tmp_path, monkeypatch):
    from app import artifacts
    monkeypatch.setattr(artifacts, "ARTIFACTS_DIR", tmp_path)
    from fastapi.testclient import TestClient
    from app.main import app

    client = TestClient(app)

    res = client.get("/api/warehouse/summary")
    assert res.status_code == 200
    body = res.json()
    assert body["available"] is False
    assert body["tables"] == []
    assert body["totals"]["measures"] == 0

    res = client.get("/api/warehouse/queries")
    assert res.status_code == 200
    assert res.json()["available"] is False
    assert res.json()["queries"] == []

    res = client.get("/api/warehouse/benchmark")
    assert res.status_code == 200
    assert res.json()["available"] is False
    assert res.json()["formats"] == []

    res = client.get("/api/warehouse/plots")
    assert res.status_code == 200
    assert res.json()["available"] is False
    assert res.json()["plots"] == []

    res = client.get("/api/warehouse/plots/daily_activity.png")
    assert res.status_code == 404
