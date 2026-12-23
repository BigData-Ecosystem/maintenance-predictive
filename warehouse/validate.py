#!/usr/bin/env python3
"""Validate the Hive/Parquet warehouse contract against its artifacts.

Reconciles:
  - Hive DDL columns/partitions with clean_parquet and machine_daily
  - declared partition list/counts with totals and query source rows
  - query result shapes and benchmark checksums
  - on-disk Parquet partition directories when present (optional pyarrow probe)
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]

CONTRACT_COLUMNS = {
    "clean_parquet": [
        "machine_id", "event_time", "temperature", "vibration", "pression", "panne", "dt",
    ],
    "machine_daily": [
        "machine_id", "dt", "rows", "panne_rows", "avg_temperature", "max_temperature",
        "avg_vibration", "max_vibration", "avg_pression", "min_pression",
    ],
}


def parse_hive_ddl(sql_text: str) -> dict[str, dict[str, list[str]]]:
    """Parse CREATE TABLE column lists and PARTITIONED BY clauses."""
    tables: dict[str, dict[str, list[str]]] = {}
    pattern = re.compile(
        r"CREATE\s+(?:EXTERNAL\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z_]\w*)\s*\((.*?)\)\s*"
        r"(?:PARTITIONED\s+BY\s*\((.*?)\))?",
        re.IGNORECASE | re.DOTALL,
    )

    def parse_cols(body: str | None) -> list[str]:
        if not body:
            return []
        cols: list[str] = []
        for line in body.split(","):
            match = re.match(r"\s*([A-Za-z_]\w*)\s+[A-Za-z]", line)
            if match:
                cols.append(match.group(1).lower())
        return cols

    for match in pattern.finditer(sql_text):
        name = match.group(1).lower()
        base = parse_cols(match.group(2))
        parts = parse_cols(match.group(3))
        tables[name] = {
            "columns": base,
            "partitioned_by": parts,
            "all_columns": base + parts,
        }
    return tables


def _table_map(summary: dict[str, Any]) -> dict[str, dict[str, Any]]:
    out = {}
    for table in summary.get("tables", []) or []:
        if isinstance(table, dict) and table.get("name"):
            out[str(table["name"])] = table
    return out


def _normalize_partitioned_by(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return [str(v).lower() for v in value]
    return [part.strip().lower() for part in str(value).split(",") if part.strip()]


def _dir_size(path: Path) -> int:
    if not path.exists():
        return 0
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def _probe_parquet(path: Path) -> dict[str, Any] | None:
    try:
        import pyarrow.parquet as pq  # type: ignore
    except Exception:
        return None
    try:
        files = sorted(path.rglob("*.parquet"))
        if not files:
            return {"files": 0, "rows": 0, "columns": []}
        total = 0
        columns: list[str] = []
        for file in files:
            meta = pq.ParquetFile(file).metadata
            total += int(meta.num_rows)
            if not columns:
                schema = pq.ParquetFile(file).schema_arrow
                columns = [name for name in schema.names]
        return {"files": len(files), "rows": total, "columns": columns}
    except Exception as exc:  # noqa: BLE001 - probe is best effort
        return {"error": str(exc)}


def validate_warehouse(
    summary: Any,
    queries_doc: Any,
    benchmark: Any = None,
    ddl_text: str | None = None,
    warehouse_dir: str | Path | None = None,
) -> dict[str, Any]:
    checks: list[dict[str, Any]] = []
    skipped: list[dict[str, str]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    if not isinstance(summary, dict) or not summary:
        check("warehouse_summary.present", False, "warehouse_summary.json manquant ou invalide")
        return {
            "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "valid": False,
            "checks": checks,
            "skipped": skipped,
            "summary": {},
        }
    check("warehouse_summary.present", True)

    totals = summary.get("totals") if isinstance(summary.get("totals"), dict) else {}
    measures = int(totals.get("measures", 0) or 0)
    days = int(totals.get("days", 0) or 0)
    partitions = summary.get("partitions") if isinstance(summary.get("partitions"), list) else []
    check("totals.positive_measures", measures > 0, f"measures={measures}")
    check("totals.days_positive", days > 0, f"days={days}")
    check(
        "totals.partitions_match_days",
        int(totals.get("partitions", 0) or 0) == len(partitions) == days,
        f"totals.partitions={totals.get('partitions')} len(partitions)={len(partitions)} days={days}",
    )
    partition_sum = int(sum(int(p.get("measures", 0) or 0) for p in partitions if isinstance(p, dict)))
    check("partitions.sum_equals_measures", partition_sum == measures, f"{partition_sum} == {measures}")
    dt_values = [str(p.get("dt", "")) for p in partitions if isinstance(p, dict)]
    check("partitions.unique_dates", len(set(dt_values)) == len(dt_values) and all(
        re.match(r"^\d{4}-\d{2}-\d{2}$", d) for d in dt_values
    ), f"dates={len(dt_values)}")
    check(
        "totals.machines_consistent",
        int(totals.get("machines", 0) or 0) > 0
        and int(totals.get("failure_measures", 0) or 0) <= measures,
        f"machines={totals.get('machines')} failures={totals.get('failure_measures')}",
    )

    tables = _table_map(summary)
    check("tables.required_present", {"clean_parquet", "machine_daily"} <= set(tables), f"tables={sorted(tables)}")
    clean = tables.get("clean_parquet", {})
    daily = tables.get("machine_daily", {})
    check(
        "clean_parquet.rows_equal_measures",
        int(clean.get("rows", -1) or 0) == measures,
        f"rows={clean.get('rows')} measures={measures}",
    )
    check(
        "clean_parquet.partitioned_by_dt",
        _normalize_partitioned_by(clean.get("partitioned_by")) == ["dt"],
        f"partitioned_by={clean.get('partitioned_by')!r}",
    )
    check("machine_daily.rows_positive", int(daily.get("rows", 0) or 0) > 0, f"rows={daily.get('rows')}")
    check(
        "machine_daily.rows_at_most_machine_days",
        int(daily.get("rows", 0) or 0) <= int(totals.get("machines", 0) or 0) * max(days, 1),
        f"daily_rows={daily.get('rows')} machines={totals.get('machines')} days={days}",
    )

    storage = summary.get("storage") if isinstance(summary.get("storage"), dict) else {}
    check(
        "storage.bytes_positive",
        int(storage.get("clean_parquet_bytes", 0) or 0) > 0
        and int(storage.get("machine_daily_bytes", 0) or 0) > 0,
        f"clean={storage.get('clean_parquet_bytes')} daily={storage.get('machine_daily_bytes')}",
    )
    check(
        "storage.compression_ratio_positive",
        float(storage.get("compression_ratio_parquet_vs_csv", 0) or 0) > 0,
        f"ratio={storage.get('compression_ratio_parquet_vs_csv')}",
    )

    if ddl_text:
        ddl = parse_hive_ddl(ddl_text)
        check(
            "ddl.required_tables",
            {"clean_parquet", "machine_daily"} <= set(ddl),
            f"ddl_tables={sorted(ddl)}",
        )
        if "clean_parquet" in ddl:
            check(
                "ddl.clean_parquet_columns",
                ddl["clean_parquet"]["all_columns"] == CONTRACT_COLUMNS["clean_parquet"],
                f"{ddl['clean_parquet']['all_columns']}",
            )
            check(
                "ddl.clean_parquet_partition_dt",
                ddl["clean_parquet"]["partitioned_by"] == ["dt"],
                f"{ddl['clean_parquet']['partitioned_by']}",
            )
            summary_cols = [str(c).lower() for c in clean.get("columns", []) or []]
            check(
                "summary.clean_parquet_columns_match_ddl",
                summary_cols == ddl["clean_parquet"]["all_columns"],
                f"summary={summary_cols}",
            )
        if "machine_daily" in ddl:
            check(
                "ddl.machine_daily_columns",
                ddl["machine_daily"]["columns"] == CONTRACT_COLUMNS["machine_daily"],
                f"{ddl['machine_daily']['columns']}",
            )
            summary_cols = [str(c).lower() for c in daily.get("columns", []) or []]
            check(
                "summary.machine_daily_columns_match_ddl",
                summary_cols == ddl["machine_daily"]["columns"],
                f"summary={summary_cols}",
            )
    else:
        skipped.append({"name": "ddl", "reason": "aucun DDL fourni"})

    if isinstance(queries_doc, dict) and isinstance(queries_doc.get("queries"), list):
        queries = [q for q in queries_doc["queries"] if isinstance(q, dict)]
        check("queries.present", len(queries) > 0, f"queries={len(queries)}")
        check(
            "queries.source_rows_equal_measures",
            int(queries_doc.get("source_rows", -1) or 0) == measures,
            f"source_rows={queries_doc.get('source_rows')} measures={measures}",
        )
        summary_q = summary.get("queries") if isinstance(summary.get("queries"), list) else []
        expected_names = [str(q.get("name", "")) for q in summary_q if isinstance(q, dict)]
        actual_names = [str(q.get("name", "")) for q in queries]
        check("queries.names_match_summary", expected_names == actual_names, f"{actual_names}")
        shape_ok = True
        detail = ""
        for q in queries:
            columns = q.get("columns") if isinstance(q.get("columns"), list) else []
            rows = q.get("rows") if isinstance(q.get("rows"), list) else []
            if int(q.get("row_count", -1)) != len(rows):
                shape_ok = False
                detail = f"{q.get('name')}: row_count={q.get('row_count')} rows={len(rows)}"
                break
            if any(len(r) != len(columns) for r in rows if isinstance(r, list)):
                shape_ok = False
                detail = f"{q.get('name')}: width mismatch"
                break
            if not str(q.get("sql", "")).strip():
                shape_ok = False
                detail = f"{q.get('name')}: sql vide"
                break
        check("queries.result_shapes", shape_ok, detail or "ok")
    else:
        check("queries.present", False, "queries_results.json manquant ou invalide")

    if benchmark is not None:
        ok_bench = isinstance(benchmark, dict) and bool(benchmark)
        check("benchmark.present", ok_bench, "benchmark.json")
        if ok_bench:
            formats = [f for f in benchmark.get("formats", []) if isinstance(f, dict)]
            names = [str(f.get("format", "")) for f in formats]
            check(
                "benchmark.required_formats",
                {"csv", "parquet", "parquet_partitioned"} <= set(names),
                f"formats={names}",
            )
            check("benchmark.consistent_flag", bool(benchmark.get("consistent_results")), "consistent_results")
            checksums = benchmark.get("checksums") if isinstance(benchmark.get("checksums"), dict) else {}
            full_values = {
                int(c.get("full_measures", -1))
                for c in checksums.values()
                if isinstance(c, dict) and "full_measures" in c
            }
            check(
                "benchmark.full_measures_match_totals",
                full_values == {measures},
                f"full_measures={sorted(full_values)} measures={measures}",
            )
            day_values = {
                int(c["day_measures"])
                for c in checksums.values()
                if isinstance(c, dict) and "day_measures" in c
            }
            if day_values:
                check("benchmark.day_checksums_consistent", len(day_values) == 1, f"day_measures={sorted(day_values)}")
            check(
                "benchmark.dataset_rows",
                int((benchmark.get("dataset") or {}).get("rows", -1) or 0) == measures,
                f"dataset.rows={(benchmark.get('dataset') or {}).get('rows')}",
            )
    else:
        skipped.append({"name": "benchmark", "reason": "benchmark.json non fourni"})

    if warehouse_dir:
        wdir = Path(warehouse_dir)
        clean_path = wdir / "parquet" / "clean"
        daily_path = wdir / "parquet" / "machine_daily"
        if not wdir.exists():
            skipped.append({"name": "warehouse_dir", "reason": f"{wdir} absent"})
        else:
            if clean_path.exists():
                disk_parts = sorted(
                    p.name.split("=", 1)[1] for p in clean_path.glob("dt=*") if p.is_dir()
                )
                summary_dates = sorted(set(dt_values))
                check(
                    "disk.partitions_match_summary",
                    disk_parts == summary_dates,
                    f"disk={disk_parts} summary={summary_dates}",
                )
                probe = _probe_parquet(clean_path)
                if probe is None:
                    skipped.append({"name": "disk.pyarrow", "reason": "pyarrow indisponible"})
                elif "error" not in probe:
                    check(
                        "disk.clean_parquet_rows",
                        int(probe.get("rows", -1)) == measures,
                        f"disk_rows={probe.get('rows')} measures={measures}",
                    )
                    cols = [str(c).lower() for c in probe.get("columns", [])]
                    if cols:
                        check(
                            "disk.clean_parquet_columns",
                            set(cols) == set(CONTRACT_COLUMNS["clean_parquet"]),
                            f"columns={cols}",
                        )
                else:
                    skipped.append({"name": "disk.pyarrow_probe", "reason": str(probe["error"])})
            else:
                skipped.append({"name": "disk.clean_parquet", "reason": f"{clean_path} absent"})
            if daily_path.exists():
                probe_daily = _probe_parquet(daily_path)
                if probe_daily and "error" not in probe_daily:
                    check(
                        "disk.machine_daily_rows",
                        int(probe_daily.get("rows", -1)) == int(daily.get("rows", -2) or -1),
                        f"disk_rows={probe_daily.get('rows')} summary_rows={daily.get('rows')}",
                    )
            else:
                skipped.append({"name": "disk.machine_daily", "reason": f"{daily_path} absent"})

    failed = [c for c in checks if not c["ok"]]
    return {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "valid": not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "failed": failed,
        "skipped": skipped,
        "summary": {
            "measures": measures,
            "machines": int(totals.get("machines", 0) or 0),
            "days": days,
            "partitions": len(partitions),
            "tables": sorted(tables),
        },
    }


def _load_json(path: Path) -> Any:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Validation de l'entrepôt Hive/Parquet")
    ap.add_argument("--artifacts", default="data/artifacts")
    ap.add_argument("--warehouse", default="data/warehouse")
    ap.add_argument("--ddl", default="warehouse/hive_ddl.sql")
    ap.add_argument("--output", default="data/artifacts/warehouse_validation.json")
    ap.add_argument("--no-disk", action="store_true", help="ignorer les vérifications de fichiers Parquet")
    args = ap.parse_args(argv)

    artifacts = Path(args.artifacts)
    summary = _load_json(artifacts / "warehouse_summary.json")
    queries_doc = _load_json(artifacts / "queries_results.json")
    benchmark = _load_json(artifacts / "benchmark.json")
    ddl_path = Path(args.ddl)
    if not ddl_path.is_absolute():
        candidate = ROOT / args.ddl
        ddl_path = candidate if candidate.exists() else ddl_path
    ddl_text = ddl_path.read_text(encoding="utf-8") if ddl_path.exists() else None

    report = validate_warehouse(
        summary,
        queries_doc,
        benchmark=benchmark,
        ddl_text=ddl_text,
        warehouse_dir=None if args.no_disk else args.warehouse,
    )
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    status = "OK" if report["valid"] else "ÉCHEC"
    print(
        f"[validate-warehouse] {status} — {report['checks_passed']}/{report.get('checks_total', 0)} "
        f"contrôles réussis, {len(report.get('skipped', []))} ignoré(s) -> {out}"
    )
    for failed in report.get("failed", []):
        print(f"  - {failed['name']}: {failed['detail']}", file=sys.stderr)
    return 0 if report["valid"] else 3


if __name__ == "__main__":
    raise SystemExit(main())
