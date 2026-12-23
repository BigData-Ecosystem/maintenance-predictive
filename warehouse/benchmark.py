#!/usr/bin/env python3
"""Benchmark CSV vs Parquet vs Parquet partitionné (Spark SQL).

For each storage layout the same two queries are executed (after a warm-up):
  - full_scan  : daily aggregation over all rows (measures, averages, failures)
  - filtered   : per-machine aggregation restricted to one day (dt = ...);
                 with partition pruning only one dt=... directory is read.

Pure helpers (speedups, checksum consistency, assembly and validation) work
without PySpark; Spark is imported lazily inside the job functions.  The job
writes ``benchmark.json`` and ``benchmark_validation.json`` and exits 3 when
the produced benchmark is inconsistent.

Usage:
  spark-submit --master local[2] warehouse/benchmark.py \
      --input data/clean --warehouse data/warehouse \
      --artifacts data/artifacts --runs 3
"""
from __future__ import annotations

import argparse
import json
import shutil
import statistics
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from build_warehouse import CSV_SCHEMA, read_clean  # noqa: E402

BENCHMARK_SCHEMA = "maintenance-predictive.benchmark/v1"
VALIDATION_SCHEMA = "maintenance-predictive.benchmark-validation/v1"
VALIDATION_FILE = "benchmark_validation.json"
REQUIRED_FORMATS = ("csv", "parquet", "parquet_partitioned")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Benchmark CSV / Parquet / Parquet partitionné")
    p.add_argument("--input", default="/app/data/clean", help="CSV nettoyé")
    p.add_argument("--warehouse", default="/app/data/warehouse", help="dossier entrepôt")
    p.add_argument("--artifacts", default="/app/data/artifacts", help="dossier artefacts JSON")
    p.add_argument("--runs", type=int, default=3, help="nombre de mesures par requête (après warm-up)")
    p.add_argument("--validate-only", action="store_true",
                   help="valide benchmark.json déjà présent et écrit benchmark_validation.json")
    p.add_argument("--log-level", default="WARN")
    return p.parse_args(argv)


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def dir_size(path: Path) -> int:
    if not path.exists():
        return 0
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


# ---------------------------------------------------------------------------
# Pure helpers (no PySpark)
# ---------------------------------------------------------------------------

def compute_speedups(results: list[dict[str, Any]], baseline_format: str = "csv") -> list[dict[str, Any]]:
    """Return copies of benchmark format results with speedup/storage ratios."""
    baseline = next(
        (r for r in results if isinstance(r, dict) and r.get("format") == baseline_format),
        None,
    )
    if baseline is None:
        raise ValueError(f"format de référence absent: {baseline_format}")
    base_full = _to_float((baseline.get("full_scan") or {}).get("median_ms"))
    base_filtered = _to_float((baseline.get("filtered_day") or {}).get("median_ms"))
    base_storage = _to_float(baseline.get("storage_bytes"))
    output: list[dict[str, Any]] = []
    for result in results:
        item = json.loads(json.dumps(result))
        full_ms = _to_float((item.get("full_scan") or {}).get("median_ms"))
        filtered_ms = _to_float((item.get("filtered_day") or {}).get("median_ms"))
        storage_bytes = _to_float(item.get("storage_bytes"))
        item["speedup_full_scan_vs_csv"] = (
            round(base_full / full_ms, 2) if base_full > 0 and full_ms > 0 else 0.0
        )
        item["speedup_filtered_vs_csv"] = (
            round(base_filtered / filtered_ms, 2) if base_filtered > 0 and filtered_ms > 0 else 0.0
        )
        item["storage_ratio_vs_csv"] = (
            round(storage_bytes / base_storage, 3) if base_storage > 0 else 0.0
        )
        output.append(item)
    return output


def checksum_values(checksums: Any, field: str = "full_measures") -> list[int]:
    """Collect one checksum field across all formats."""
    raw = checksums if isinstance(checksums, dict) else {}
    return [
        _to_int(item.get(field))
        for item in raw.values()
        if isinstance(item, dict) and field in item
    ]


def consistency_status(
    checksums: Any,
    expected_rows: int | None = None,
    machines: int | None = None,
) -> dict[str, Any]:
    """Check that every layout computed the same row counts."""
    full = checksum_values(checksums, "full_measures")
    day = checksum_values(checksums, "day_measures")
    full_ok = bool(full) and len(set(full)) == 1
    day_ok = bool(day) and len(set(day)) == 1
    expected_ok = True if expected_rows is None else (bool(full) and set(full) == {int(expected_rows)})
    machines_ok = True if machines is None else int(machines) > 0
    return {
        "consistent": full_ok and day_ok and expected_ok and machines_ok,
        "full_measures": full,
        "day_measures": day,
        "full_consistent": full_ok,
        "day_consistent": day_ok,
        "expected_rows_ok": expected_ok,
        "machines_ok": machines_ok,
    }


def assemble_benchmark(
    *,
    generated_at: str,
    benchmark_seconds: float,
    input_path: str,
    total_rows: int,
    machines: int,
    dates: list[str],
    filtered_dt: str,
    runs: int,
    results: list[dict[str, Any]],
    checksums: dict[str, dict[str, int]],
    notes: list[str] | None = None,
    compute_ratios: bool = True,
) -> dict[str, Any]:
    """Assemble benchmark.json using the shared consistency contract."""
    ratios = compute_speedups(results) if compute_ratios else list(results)
    consistency = consistency_status(checksums, expected_rows=int(total_rows), machines=int(machines))
    return {
        "schema": BENCHMARK_SCHEMA,
        "generated_at": generated_at,
        "benchmark_seconds": round(float(benchmark_seconds), 2),
        "dataset": {
            "source": input_path,
            "rows": int(total_rows),
            "machines": int(machines),
            "days": list(dates),
            "filtered_dt": str(filtered_dt),
        },
        "runs": int(runs),
        "formats": ratios,
        "checksums": checksums,
        "consistent_results": bool(consistency["consistent"]),
        "consistency": consistency,
        "notes": list(notes or []),
    }


def validate_benchmark(benchmark: Any) -> dict[str, Any]:
    """Validate benchmark.json consistency, metrics and derived ratios."""
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    raw = benchmark if isinstance(benchmark, dict) else {}
    check("benchmark.present", bool(raw), "benchmark.json" if raw else "absent ou invalide")
    if not raw:
        failed = [c for c in checks if not c["ok"]]
        return {
            "schema": VALIDATION_SCHEMA,
            "valid": False,
            "checks_total": len(checks),
            "checks_passed": len(checks) - len(failed),
            "checks": checks,
            "failed": failed,
            "issues": [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed],
        }

    check(
        "benchmark.schema",
        raw.get("schema") in (None, BENCHMARK_SCHEMA),
        f"schema={raw.get('schema')!r}",
    )
    dataset = raw.get("dataset") if isinstance(raw.get("dataset"), dict) else {}
    rows = _to_int(dataset.get("rows"))
    machines = _to_int(dataset.get("machines"))
    dates = dataset.get("days") if isinstance(dataset.get("days"), list) else []
    filtered_dt = str(dataset.get("filtered_dt", ""))
    check(
        "dataset.positive",
        rows > 0 and machines > 0 and bool(dates),
        f"rows={rows} machines={machines} days={len(dates)}",
    )
    check(
        "dataset.filtered_dt",
        bool(filtered_dt) and str(filtered_dt) in {str(d) for d in dates},
        f"filtered_dt={filtered_dt} days={dates}",
    )
    runs = _to_int(raw.get("runs"))
    check("benchmark.runs", runs > 0, f"runs={runs}")

    formats = raw.get("formats") if isinstance(raw.get("formats"), list) else []
    names = [str(f.get("format", "")) for f in formats if isinstance(f, dict)]
    check(
        "formats.required",
        set(REQUIRED_FORMATS) <= set(names) and len(names) == len(set(names)),
        f"formats={names}",
    )
    checksums = raw.get("checksums") if isinstance(raw.get("checksums"), dict) else {}
    consistency = consistency_status(checksums, expected_rows=rows, machines=machines)
    check(
        "checksums.full_measures",
        consistency["full_consistent"] and consistency["expected_rows_ok"],
        f"full={consistency['full_measures']} rows={rows}",
    )
    check(
        "checksums.day_measures",
        consistency["day_consistent"] and all(v > 0 for v in consistency["day_measures"]),
        f"day={consistency['day_measures']}",
    )
    check(
        "checksums.all_formats",
        set(checksums) == set(REQUIRED_FORMATS),
        f"checksum_formats={sorted(checksums)}",
    )
    check(
        "consistent_results",
        bool(raw.get("consistent_results")) and consistency["consistent"],
        f"declared={raw.get('consistent_results')} computed={consistency['consistent']}",
    )

    format_errors: list[str] = []
    for item in formats:
        if not isinstance(item, dict):
            format_errors.append("format non-dict")
            continue
        fmt = str(item.get("format", "?"))
        if not str(item.get("label", "")).strip():
            format_errors.append(f"{fmt}:label")
        storage_bytes = _to_int(item.get("storage_bytes"))
        storage_kb = _to_float(item.get("storage_kb"))
        if storage_bytes <= 0 or storage_kb <= 0:
            format_errors.append(f"{fmt}:storage")
        elif abs(storage_kb - storage_bytes / 1024) > 1.0:
            format_errors.append(f"{fmt}:storage_kb")
        if str(item.get("filtered_dt", "")) != filtered_dt:
            format_errors.append(f"{fmt}:filtered_dt")
        for section in ("full_scan", "filtered_day"):
            doc = item.get(section) if isinstance(item.get(section), dict) else {}
            measured = doc.get("runs_ms") if isinstance(doc.get("runs_ms"), list) else []
            median = _to_float(doc.get("median_ms"))
            if median <= 0:
                format_errors.append(f"{fmt}:{section}.median_ms")
            if len(measured) != runs or not measured or any(_to_float(x) <= 0 for x in measured):
                format_errors.append(f"{fmt}:{section}.runs_ms")
            else:
                expected_median = statistics.median(_to_float(x) for x in measured)
                if abs(median - expected_median) > 0.2:
                    format_errors.append(f"{fmt}:{section}.median_mismatch")
                for key, expected_value in (
                    ("min_ms", min(_to_float(x) for x in measured)),
                    ("max_ms", max(_to_float(x) for x in measured)),
                    ("mean_ms", statistics.mean(_to_float(x) for x in measured)),
                ):
                    if abs(_to_float(doc.get(key)) - expected_value) > 0.2:
                        format_errors.append(f"{fmt}:{section}.{key}")
    check("formats.metrics", not format_errors, f"erreurs={format_errors}" if format_errors else f"{len(formats)} formats")

    ratio_errors: list[str] = []
    if names and all(f in names for f in REQUIRED_FORMATS):
        try:
            expected = compute_speedups(formats)
        except ValueError as exc:
            ratio_errors.append(str(exc))
        else:
            by_name = {str(r["format"]): r for r in expected}
            for item in formats:
                if not isinstance(item, dict):
                    continue
                fmt = str(item.get("format"))
                computed = by_name.get(fmt, {})
                for key in ("speedup_full_scan_vs_csv", "speedup_filtered_vs_csv", "storage_ratio_vs_csv"):
                    if abs(_to_float(item.get(key)) - _to_float(computed.get(key))) > 0.02:
                        ratio_errors.append(f"{fmt}:{key}")
    else:
        ratio_errors.append("formats requis absents")
    check("formats.ratios", not ratio_errors, f"erreurs={ratio_errors}" if ratio_errors else "ratios cohérents")
    check(
        "notes.present",
        isinstance(raw.get("notes"), list) and bool(raw.get("notes")),
        f"notes={len(raw.get('notes') or [])}",
    )

    failed = [c for c in checks if not c["ok"]]
    return {
        "schema": VALIDATION_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "valid": bool(checks) and not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "failed": failed,
        "issues": [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed],
        "summary": {
            "rows": rows,
            "machines": machines,
            "days": len(dates),
            "runs": runs,
            "formats": names,
        },
    }


def write_validation(artifacts: str | Path, benchmark: Any, filename: str = VALIDATION_FILE) -> dict[str, Any]:
    art = Path(artifacts)
    art.mkdir(parents=True, exist_ok=True)
    report = validate_benchmark(benchmark)
    target = art / filename
    tmp = target.with_name(target.name + ".tmp")
    tmp.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp.replace(target)
    return report


# ---------------------------------------------------------------------------
# Spark job helpers (PySpark imported lazily)
# ---------------------------------------------------------------------------

def load_csv_df(spark: Any, input_path: str) -> Any:
    from pyspark.sql import functions as F  # noqa: PLC0415

    raw = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("emptyValue", "")
        .schema(CSV_SCHEMA)
        .csv(input_path)
    )
    return (
        raw.filter(
            F.col("machine_id").isNotNull()
            & (F.col("machine_id") != "machine_id")
            & F.col("machine_id").rlike("^M[0-9]+$")
            & F.col("event_time").isNotNull()
        )
        .withColumn("event_ts", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss"))
        .filter(
            F.col("event_ts").isNotNull()
            & F.col("temperature").between(-20.0, 200.0)
            & F.col("vibration").between(0.0, 100.0)
            & F.col("pression").between(0.0, 20.0)
            & F.col("panne").isin(0, 1)
        )
        .dropDuplicates(["machine_id", "event_ts"])
        .select(
            "machine_id",
            "temperature",
            "vibration",
            "pression",
            "panne",
            F.date_format("event_ts", "yyyy-MM-dd").alias("dt"),
        )
    )


def run_full_scan(spark: Any, df: Any) -> tuple[int, int]:
    df.createOrReplaceTempView("bench_src")
    rows = spark.sql(
        """
        SELECT dt,
               COUNT(*) AS measures,
               ROUND(AVG(temperature), 2) AS avg_temperature,
               ROUND(AVG(vibration), 2) AS avg_vibration,
               SUM(CASE WHEN panne = 1 THEN 1 ELSE 0 END) AS failure_measures
        FROM bench_src
        GROUP BY dt
        ORDER BY dt
        """
    ).collect()
    return len(rows), sum(int(r["measures"]) for r in rows)


def run_filtered_day(spark: Any, df: Any, day: str) -> tuple[int, int]:
    df.createOrReplaceTempView("bench_src")
    rows = spark.sql(
        f"""
        SELECT machine_id,
               COUNT(*) AS measures,
               ROUND(AVG(temperature), 2) AS avg_temperature,
               ROUND(MAX(vibration), 2) AS max_vibration,
               SUM(CASE WHEN panne = 1 THEN 1 ELSE 0 END) AS failure_measures
        FROM bench_src
        WHERE dt = '{day}'
        GROUP BY machine_id
        ORDER BY machine_id
        """
    ).collect()
    return len(rows), sum(int(r["measures"]) for r in rows)


def time_runs(func, runs: int) -> dict[str, Any]:
    times: list[float] = []
    result = None
    for _ in range(runs):
        t0 = time.perf_counter()
        result = func()
        times.append(round((time.perf_counter() - t0) * 1000, 1))
    return {
        "runs_ms": times,
        "min_ms": round(min(times), 1),
        "median_ms": round(statistics.median(times), 1),
        "max_ms": round(max(times), 1),
        "mean_ms": round(statistics.mean(times), 1),
        "result": result,
    }


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------

def _emit_validation(artifacts: Path, benchmark: Any) -> int:
    report = write_validation(artifacts, benchmark)
    status = "OK" if report["valid"] else "ÉCHEC"
    print(
        f"[bench] validation {status} — {report['checks_passed']}/{report['checks_total']} contrôles "
        f"→ {artifacts / VALIDATION_FILE}",
        flush=True,
    )
    for issue in report["issues"]:
        print(f"[bench]   - {issue}", file=sys.stderr)
    return 0 if report["valid"] else 3


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    artifacts = Path(args.artifacts)
    if args.validate_only:
        path = artifacts / "benchmark.json"
        try:
            benchmark = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            benchmark = None
        return _emit_validation(artifacts, benchmark)

    t0 = time.time()
    runs = max(1, int(args.runs))
    warehouse = Path(args.warehouse)
    artifacts.mkdir(parents=True, exist_ok=True)
    warehouse.mkdir(parents=True, exist_ok=True)

    from pyspark.sql import SparkSession  # noqa: PLC0415

    spark = (
        SparkSession.builder.appName("MaintenanceBenchmark")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(args.log_level)

    clean_df = load_csv_df(spark, args.input)
    clean_df = clean_df.cache()
    total_rows = clean_df.count()
    machines = clean_df.select("machine_id").distinct().count()
    dates = sorted(r["dt"] for r in clean_df.select("dt").distinct().collect())
    if not dates:
        print("[bench] ERREUR: aucune donnée", file=sys.stderr)
        spark.stop()
        return 2
    day = dates[0]
    print(f"[bench] {total_rows:,} lignes · {machines} machines · jours={dates} · runs={runs}", flush=True)

    # Flat (non-partitioned) Parquet copy for a fair layout comparison
    flat_path = warehouse / "benchmark" / "parquet_flat"
    if flat_path.exists():
        shutil.rmtree(flat_path)
    clean_df.write.mode("overwrite").parquet(str(flat_path))

    partitioned_path = warehouse / "parquet" / "clean"
    if not partitioned_path.exists():
        print("[bench] entrepôt partitionné absent, construction…", flush=True)
        clean_df.write.mode("overwrite").partitionBy("dt").parquet(str(partitioned_path))

    csv_path = Path(args.input)
    layouts = [
        {
            "format": "csv",
            "label": "CSV brut (texte)",
            "storage_bytes": int(dir_size(csv_path)) if "://" not in args.input else 0,
            "load": lambda: load_csv_df(spark, args.input),
        },
        {
            "format": "parquet",
            "label": "Parquet non partitionné",
            "storage_bytes": int(dir_size(flat_path)),
            "load": lambda: spark.read.parquet(str(flat_path)),
        },
        {
            "format": "parquet_partitioned",
            "label": "Parquet partitionné par dt",
            "storage_bytes": int(dir_size(partitioned_path)),
            "load": lambda: spark.read.parquet(str(partitioned_path)),
        },
    ]

    results: list[dict[str, Any]] = []
    checksums: dict[str, dict[str, int]] = {}
    for layout in layouts:
        fmt = layout["format"]
        print(f"[bench] {fmt}: chargement…", flush=True)
        df = layout["load"]()
        df.createOrReplaceTempView("bench_src")
        # Warm-up (JIT, metadata listing, file footer cache)
        rows_full, sum_full = run_full_scan(spark, df)
        rows_day, sum_day = run_filtered_day(spark, df, day)

        full = time_runs(lambda: run_full_scan(spark, df), runs)
        filtered = time_runs(lambda: run_filtered_day(spark, df, day), runs)
        _, full_sum_check = full["result"]
        _, day_sum_check = filtered["result"]
        checksums[fmt] = {"full_measures": int(full_sum_check), "day_measures": int(day_sum_check)}
        results.append(
            {
                "format": fmt,
                "label": layout["label"],
                "storage_bytes": layout["storage_bytes"],
                "storage_kb": round(layout["storage_bytes"] / 1024, 1),
                "full_scan": {k: v for k, v in full.items() if k != "result"},
                "full_scan_days": rows_full,
                "filtered_day": {k: v for k, v in filtered.items() if k != "result"},
                "filtered_day_machines": rows_day,
                "filtered_dt": day,
            }
        )
        print(
            f"[bench]   {fmt}: full_scan médiane {full['median_ms']} ms · "
            f"jour filtré médiane {filtered['median_ms']} ms · {layout['storage_bytes']/1024:.1f} Ko",
            flush=True,
        )

    notes = [
        "Même machine Spark (local[2]), même session, warm-up puis mesures répétées.",
        "full_scan : agrégation quotidienne sur toutes les lignes.",
        "filtered_day : agrégation par machine restreinte à dt=%s ; le Parquet partitionné ne lit que le dossier dt=%s (partition pruning)." % (day, day),
        "Les temps incluent l'analyse Spark, la lecture des fichiers et la collecte des résultats.",
    ]
    benchmark = assemble_benchmark(
        generated_at=time.strftime("%Y-%m-%d %H:%M:%S"),
        benchmark_seconds=time.time() - t0,
        input_path=args.input,
        total_rows=int(total_rows),
        machines=int(machines),
        dates=dates,
        filtered_dt=day,
        runs=runs,
        results=results,
        checksums=checksums,
        notes=notes,
    )
    target = artifacts / "benchmark.json"
    tmp = target.with_name(target.name + ".tmp")
    tmp.write_text(json.dumps(benchmark, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp.replace(target)
    print(
        f"[bench] terminé en {benchmark['benchmark_seconds']}s · résultats cohérents={benchmark['consistent_results']}",
        flush=True,
    )
    spark.stop()
    return _emit_validation(artifacts, benchmark)


if __name__ == "__main__":
    raise SystemExit(main())
