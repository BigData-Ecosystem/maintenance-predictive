#!/usr/bin/env python3
"""Build the Parquet warehouse and run the analytical SQL queries.

Pipeline:
  1. Read cleaned CSV (Pig output, local directory or HDFS URI)
  2. Write a Parquet table partitioned by date (dt = yyyy-MM-dd)
  3. Write an aggregated machine_daily Parquet table
  4. Run warehouse/queries.sql (6 named queries) and save results
  5. Write data/artifacts/warehouse_summary.json and queries_results.json
  6. Validate the build (totals, tables, queries, on-disk Parquet layout)

The pure-Python helpers (summary assembly, validation, disk layout checks)
do not import PySpark; the Spark functions import it lazily so this module
can be imported without a local Spark installation.
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from pathlib import Path
from typing import Any, Iterable

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import parse_sql_queries, run_named_queries  # noqa: E402

CSV_FIELDS = [
    ("machine_id", "string"),
    ("event_time", "string"),
    ("temperature", "double"),
    ("vibration", "double"),
    ("pression", "double"),
    ("panne", "int"),
]
CLEAN_COLUMNS = ["machine_id", "event_time", "temperature", "vibration", "pression", "panne", "dt"]
MACHINE_DAILY_COLUMNS = [
    "machine_id",
    "dt",
    "rows",
    "panne_rows",
    "avg_temperature",
    "max_temperature",
    "avg_vibration",
    "max_vibration",
    "avg_pression",
    "min_pression",
]
CLEAN_PARQUET_REL = "parquet/clean"
MACHINE_DAILY_REL = "parquet/machine_daily"
BUILD_VALIDATION_SCHEMA = "maintenance-predictive.warehouse-build-validation/v1"

try:  # pragma: no cover - exercised in the Spark image
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    CSV_SCHEMA = StructType(
        [
            StructField("machine_id", StringType(), True),
            StructField("event_time", StringType(), True),
            StructField("temperature", DoubleType(), True),
            StructField("vibration", DoubleType(), True),
            StructField("pression", DoubleType(), True),
            StructField("panne", IntegerType(), True),
        ]
    )
    _HAS_PYSPARK = True
except Exception:  # noqa: BLE001 - pure helpers must work without PySpark
    DataFrame = Any  # type: ignore[assignment,misc]
    SparkSession = Any  # type: ignore[assignment,misc]
    F = None  # type: ignore[assignment]
    CSV_SCHEMA = None  # type: ignore[assignment]
    _HAS_PYSPARK = False


def _require_spark() -> None:
    if not _HAS_PYSPARK:
        raise RuntimeError("PySpark est requis pour la construction de l'entrepôt")


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def partition_plan(dates: Iterable[Any]) -> list[dict[str, Any]]:
    """Sorted distinct partition dates with a placeholder measure count."""
    ordered = sorted({str(d).strip() for d in dates if str(d).strip()})
    return [{"dt": dt, "measures": 0} for dt in ordered]


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Entrepôt Parquet partitionné + requêtes SQL")
    p.add_argument("--input", default="/app/data/clean", help="CSV nettoyé (fichier, dossier ou URI HDFS)")
    p.add_argument("--warehouse", default="/app/data/warehouse", help="dossier de sortie de l'entrepôt")
    p.add_argument("--artifacts", default="/app/data/artifacts", help="dossier des artefacts JSON")
    p.add_argument("--queries", default="warehouse/queries.sql", help="fichier SQL nommé")
    p.add_argument("--log-level", default="WARN")
    return p.parse_args()


def dir_size(path: Path) -> int:
    if not path.exists():
        return 0
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def local_path_size(path_arg: str) -> int:
    """Size of a local file/dir (returns 0 for HDFS URIs)."""
    if "://" in path_arg:
        return 0
    return dir_size(Path(path_arg))


def read_clean(df_path: str, spark: SparkSession) -> DataFrame:
    _require_spark()
    raw = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("emptyValue", "")
        .schema(CSV_SCHEMA)
        .csv(df_path)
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
            F.col("event_ts").alias("event_time"),
            "temperature",
            "vibration",
            "pression",
            "panne",
            F.date_format("event_ts", "yyyy-MM-dd").alias("dt"),
        )
    )


def assemble_build_summary(
    *,
    generated_at: str,
    build_seconds: float,
    input_path: str,
    rows_clean: int,
    distinct_machines: int,
    distinct_days: int,
    failure_rows: int,
    partitions: list[dict[str, Any]],
    clean_bytes: int,
    parquet_bytes: int,
    daily_bytes: int,
    daily_rows: int,
    queries: list[dict[str, Any]],
    query_results: list[dict[str, Any]],
    clean_rel: str = CLEAN_PARQUET_REL,
    daily_rel: str = MACHINE_DAILY_REL,
) -> dict[str, Any]:
    """Assemble the warehouse summary document from build statistics."""
    clean_bytes = int(clean_bytes)
    parquet_bytes = int(parquet_bytes)
    daily_bytes = int(daily_bytes)
    return {
        "generated_at": generated_at,
        "build_seconds": round(float(build_seconds), 2),
        "source": {"input": input_path, "rows_clean": int(rows_clean), "csv_bytes": clean_bytes},
        "totals": {
            "measures": int(rows_clean),
            "machines": int(distinct_machines),
            "days": int(distinct_days),
            "failure_measures": int(failure_rows),
            "partitions": len(partitions),
        },
        "partitions": partitions,
        "hive_database": "maintenance",
        "hive_ddl": "warehouse/hive_ddl.sql",
        "tables": [
            {
                "name": "clean_parquet",
                "format": "Parquet",
                "layout": "partitionné par dt",
                "partitioned_by": "dt",
                "rows": int(rows_clean),
                "partitions": partitions,
                "columns": list(CLEAN_COLUMNS),
                "size_bytes": parquet_bytes,
                "path": f"data/{clean_rel}",
            },
            {
                "name": "machine_daily",
                "format": "Parquet",
                "layout": "agrégée machine × jour",
                "partitioned_by": None,
                "rows": int(daily_rows),
                "partitions": [],
                "columns": list(MACHINE_DAILY_COLUMNS),
                "size_bytes": daily_bytes,
                "path": f"data/{daily_rel}",
            },
        ],
        "storage": {
            "clean_csv_bytes": clean_bytes,
            "clean_parquet_bytes": parquet_bytes,
            "machine_daily_bytes": daily_bytes,
            "compression_ratio_parquet_vs_csv": round(
                clean_bytes / parquet_bytes, 2
            )
            if parquet_bytes
            else 0.0,
        },
        "queries": [
            {
                "name": q["name"],
                "title": q["title"],
                "rows": r["row_count"],
                "elapsed_ms": r["elapsed_ms"],
            }
            for q, r in zip(queries, query_results)
        ],
    }


def _has_parquet_magic(path: Path) -> bool:
    try:
        with path.open("rb") as fh:
            return fh.read(4) == b"PAR1"
    except OSError:
        return False


def _parquet_data_files(directory: Path) -> list[Path]:
    if not directory.exists():
        return []
    return sorted(
        p
        for p in directory.rglob("*")
        if p.is_file()
        and not p.name.startswith(".")
        and not p.name.startswith("_")
        and not p.name.endswith(".crc")
    )


def disk_layout_checks(warehouse_dir: str | Path, summary: Any) -> list[dict[str, Any]]:
    """Evidence checks on the actual Parquet layout (no pyarrow needed)."""
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    wdir = Path(warehouse_dir)
    summary = summary if isinstance(summary, dict) else {}
    clean_dir = wdir / CLEAN_PARQUET_REL
    daily_dir = wdir / MACHINE_DAILY_REL
    partitions = summary.get("partitions") if isinstance(summary.get("partitions"), list) else []
    expected_parts = sorted(str(p.get("dt")) for p in partitions if isinstance(p, dict) and p.get("dt"))
    disk_parts = (
        sorted(p.name.split("=", 1)[1] for p in clean_dir.glob("dt=*") if p.is_dir())
        if clean_dir.is_dir()
        else []
    )
    check("disk.clean_dir", clean_dir.is_dir(), str(clean_dir))
    check(
        "disk.clean_partitions",
        bool(expected_parts) and disk_parts == expected_parts,
        f"disk={disk_parts} summary={expected_parts}",
    )
    clean_files = _parquet_data_files(clean_dir)
    check(
        "disk.clean_files",
        bool(clean_files),
        f"{len(clean_files)} fichier(s) de données",
    )
    check(
        "disk.clean_parquet_magic",
        bool(clean_files) and all(_has_parquet_magic(p) for p in clean_files),
        "en-tête PAR1 des fichiers Parquet",
    )
    per_partition_ok = True
    for dt in expected_parts:
        part_files = _parquet_data_files(clean_dir / f"dt={dt}")
        if not part_files or not all(_has_parquet_magic(p) for p in part_files):
            per_partition_ok = False
    check(
        "disk.clean_partitions_non_empty",
        bool(expected_parts) and per_partition_ok,
        f"partitions={len(expected_parts)}",
    )
    daily_files = _parquet_data_files(daily_dir)
    check("disk.machine_daily_dir", daily_dir.is_dir(), str(daily_dir))
    check(
        "disk.machine_daily_files",
        bool(daily_files) and all(_has_parquet_magic(p) for p in daily_files),
        f"{len(daily_files)} fichier(s)",
    )
    return checks


def validate_build_summary(
    summary: Any,
    queries_results: Any = None,
    warehouse_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Validate the warehouse summary, query results and optional disk layout."""
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    summary_ok = isinstance(summary, dict) and bool(summary)
    check("summary.present", summary_ok, "warehouse_summary.json" if summary_ok else "absent ou invalide")
    if not summary_ok:
        return _build_report(checks)

    totals = summary.get("totals") if isinstance(summary.get("totals"), dict) else {}
    measures = _to_int(totals.get("measures"))
    machines = _to_int(totals.get("machines"))
    days = _to_int(totals.get("days"))
    partitions = summary.get("partitions") if isinstance(summary.get("partitions"), list) else []
    check("totals.positive", measures > 0 and machines > 0 and days > 0, f"measures={measures} machines={machines} days={days}")
    check(
        "totals.partitions_match",
        _to_int(totals.get("partitions")) == len(partitions) == days and days > 0,
        f"partitions={totals.get('partitions')} len={len(partitions)} days={days}",
    )
    part_dates = [str(p.get("dt", "")) for p in partitions if isinstance(p, dict)]
    part_sum = sum(_to_int(p.get("measures")) for p in partitions if isinstance(p, dict))
    check(
        "partitions.unique_dates_sum",
        len(set(part_dates)) == len(part_dates)
        and bool(part_dates)
        and all(part_dates)
        and part_sum == measures
        and all(_to_int(p.get("measures")) >= 0 for p in partitions if isinstance(p, dict)),
        f"dates={len(set(part_dates))} sum={part_sum} measures={measures}",
    )

    tables = summary.get("tables") if isinstance(summary.get("tables"), list) else []
    table_map = {str(t.get("name")): t for t in tables if isinstance(t, dict) and t.get("name")}
    check(
        "tables.required",
        {"clean_parquet", "machine_daily"} <= set(table_map),
        f"tables={sorted(table_map)}",
    )
    clean = table_map.get("clean_parquet") or {}
    daily = table_map.get("machine_daily") or {}
    if clean:
        check(
            "tables.clean_parquet",
            clean.get("format") == "Parquet"
            and clean.get("partitioned_by") == "dt"
            and _to_int(clean.get("rows")) == measures
            and list(clean.get("columns") or []) == CLEAN_COLUMNS,
            f"rows={clean.get('rows')} partition={clean.get('partitioned_by')}",
        )
    if daily:
        check(
            "tables.machine_daily",
            daily.get("format") == "Parquet"
            and 0 < _to_int(daily.get("rows")) <= max(measures, machines)
            and list(daily.get("columns") or []) == MACHINE_DAILY_COLUMNS,
            f"rows={daily.get('rows')} measures={measures}",
        )

    storage = summary.get("storage") if isinstance(summary.get("storage"), dict) else {}
    clean_csv_bytes = _to_int(storage.get("clean_csv_bytes"))
    clean_parquet_bytes = _to_int(storage.get("clean_parquet_bytes"))
    machine_daily_bytes = _to_int(storage.get("machine_daily_bytes"))
    ratio = _to_float(storage.get("compression_ratio_parquet_vs_csv"))
    expected_ratio = round(clean_csv_bytes / clean_parquet_bytes, 2) if clean_parquet_bytes else 0.0
    check(
        "storage.positive",
        clean_csv_bytes > 0 and clean_parquet_bytes > 0 and machine_daily_bytes > 0,
        f"csv={clean_csv_bytes} parquet={clean_parquet_bytes} daily={machine_daily_bytes}",
    )
    check(
        "storage.ratio_consistent",
        clean_parquet_bytes > 0 and abs(ratio - expected_ratio) <= 0.05,
        f"stored={ratio} computed={expected_ratio}",
    )

    queries = summary.get("queries") if isinstance(summary.get("queries"), list) else []
    query_names = [str(q.get("name", "")) for q in queries if isinstance(q, dict)]
    check(
        "queries.declared",
        bool(queries)
        and all(query_names)
        and len(set(query_names)) == len(query_names)
        and all(_to_int(q.get("rows")) >= 0 for q in queries if isinstance(q, dict)),
        f"{len(queries)} requête(s)",
    )
    if queries_results is not None:
        doc_ok = isinstance(queries_results, dict) and isinstance(queries_results.get("queries"), list)
        check("queries_results.present", doc_ok, "queries_results.json")
        if doc_ok:
            qr = [q for q in queries_results["queries"] if isinstance(q, dict)]
            qr_names = [str(q.get("name", "")) for q in qr]
            check(
                "queries_results.names_match",
                qr_names == query_names,
                f"results={qr_names} summary={query_names}",
            )
            check(
                "queries_results.source_rows",
                _to_int(queries_results.get("source_rows")) == measures,
                f"source_rows={queries_results.get('source_rows')} measures={measures}",
            )
            shapes_ok = True
            declared_rows_ok = True
            for item, declared in zip(qr, queries):
                rows = item.get("rows") if isinstance(item.get("rows"), list) else []
                columns = item.get("columns") if isinstance(item.get("columns"), list) else []
                if _to_int(item.get("row_count")) != len(rows):
                    shapes_ok = False
                if any(not isinstance(row, list) or len(row) != len(columns) for row in rows):
                    shapes_ok = False
                declared_map = declared if isinstance(declared, dict) else {}
                if _to_int(declared_map.get("rows")) != len(rows):
                    declared_rows_ok = False
            check("queries_results.row_counts", shapes_ok and len(qr) == len(queries), f"results={len(qr)}")
            check("queries_summary_rows_match", declared_rows_ok, "lignes du résumé = résultats")
    else:
        check("queries_results.present", True, "non fourni (contrôle limité au résumé)", )

    if warehouse_dir is not None:
        checks.extend(disk_layout_checks(warehouse_dir, summary))
    return _build_report(checks)


def _build_report(checks: list[dict[str, Any]]) -> dict[str, Any]:
    failed = [c for c in checks if not c["ok"]]
    return {
        "schema": BUILD_VALIDATION_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "valid": bool(checks) and not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "failed": failed,
        "issues": [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed],
    }


def main() -> int:
    args = parse_args()
    t0 = time.time()
    warehouse = Path(args.warehouse)
    artifacts = Path(args.artifacts)
    artifacts.mkdir(parents=True, exist_ok=True)
    warehouse.mkdir(parents=True, exist_ok=True)

    queries_path = Path(args.queries)
    if not queries_path.is_absolute():
        queries_path = Path(__file__).resolve().parent / queries_path.name
    queries = parse_sql_queries(queries_path.read_text(encoding="utf-8"))
    print(f"[warehouse] {len(queries)} requêtes SQL chargées depuis {queries_path.name}", flush=True)

    _require_spark()
    spark = (
        SparkSession.builder.appName("MaintenanceWarehouse")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(args.log_level)

    print(f"[warehouse] lecture de {args.input}", flush=True)
    clean = read_clean(args.input, spark)
    total_rows = clean.count()
    distinct_machines = clean.select("machine_id").distinct().count()
    distinct_days = clean.select("dt").distinct().count()
    failure_rows = clean.filter(F.col("panne") == 1).count()
    print(f"[warehouse] {total_rows:,} mesures · {distinct_machines} machines · {distinct_days} jour(s) · {failure_rows:,} pannes", flush=True)
    if total_rows == 0:
        print("[warehouse] ERREUR: aucune mesure valide en entrée", file=sys.stderr)
        spark.stop()
        return 2

    # 1) Parquet partitionné par date
    clean_path = warehouse / CLEAN_PARQUET_REL
    if clean_path.exists():
        shutil.rmtree(clean_path)
    clean.write.mode("overwrite").partitionBy("dt").parquet(str(clean_path))
    print(f"[warehouse] Parquet partitionné écrit: {clean_path}", flush=True)

    # 2) Table agrégée machine_daily
    daily_path = warehouse / MACHINE_DAILY_REL
    if daily_path.exists():
        shutil.rmtree(daily_path)
    machine_daily = (
        clean.groupBy("machine_id", "dt")
        .agg(
            F.count("*").alias("rows"),
            F.sum(F.when(F.col("panne") == 1, 1).otherwise(0)).cast("bigint").alias("panne_rows"),
            F.round(F.avg("temperature"), 3).alias("avg_temperature"),
            F.round(F.max("temperature"), 3).alias("max_temperature"),
            F.round(F.avg("vibration"), 3).alias("avg_vibration"),
            F.round(F.max("vibration"), 3).alias("max_vibration"),
            F.round(F.avg("pression"), 3).alias("avg_pression"),
            F.round(F.min("pression"), 3).alias("min_pression"),
        )
    )
    machine_daily.write.mode("overwrite").parquet(str(daily_path))
    daily_rows = machine_daily.count()
    print(f"[warehouse] table machine_daily écrite: {daily_rows:,} lignes", flush=True)

    # 3) Requêtes SQL sur les tables Parquet (vues temporaires compatibles Hive)
    spark.read.parquet(str(clean_path)).createOrReplaceTempView("clean_parquet")
    spark.read.parquet(str(daily_path)).createOrReplaceTempView("machine_daily")

    partitions = [
        {"dt": r["dt"], "measures": int(r["measures"])}
        for r in clean.groupBy("dt").agg(F.count("*").alias("measures")).orderBy("dt").collect()
    ]
    plan_dates = [p["dt"] for p in partition_plan(p["dt"] for p in partitions)]
    partitions = sorted(partitions, key=lambda p: p["dt"])
    if [p["dt"] for p in partitions] != plan_dates:
        print("[warehouse] ERREUR: partitions incohérentes", file=sys.stderr)
        spark.stop()
        return 3

    print(f"[warehouse] exécution des {len(queries)} requêtes…", flush=True)
    query_results = run_named_queries(spark, queries, max_rows=200)
    for result in query_results:
        print(
            f"[warehouse]   - {result['name']}: {result['row_count']} ligne(s) "
            f"en {result['elapsed_ms']} ms",
            flush=True,
        )

    clean_bytes = local_path_size(args.input)
    parquet_bytes = dir_size(clean_path)
    daily_bytes = dir_size(daily_path)
    summary = assemble_build_summary(
        generated_at=time.strftime("%Y-%m-%d %H:%M:%S"),
        build_seconds=time.time() - t0,
        input_path=args.input,
        rows_clean=total_rows,
        distinct_machines=distinct_machines,
        distinct_days=distinct_days,
        failure_rows=failure_rows,
        partitions=partitions,
        clean_bytes=clean_bytes,
        parquet_bytes=parquet_bytes,
        daily_bytes=daily_bytes,
        daily_rows=daily_rows,
        queries=queries,
        query_results=query_results,
    )
    queries_doc = {
        "generated_at": summary["generated_at"],
        "source_rows": int(total_rows),
        "queries": query_results,
    }
    (artifacts / "warehouse_summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (artifacts / "queries_results.json").write_text(
        json.dumps(queries_doc, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    validation = validate_build_summary(summary, queries_doc, warehouse_dir=warehouse)
    (artifacts / "warehouse_build_validation.json").write_text(
        json.dumps(validation, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    if not validation["valid"]:
        print(
            "[warehouse] ERREUR: validation du build échouée "
            f"({len(validation['issues'])} problème(s))",
            file=sys.stderr,
        )
        for issue in validation["issues"]:
            print(f"[warehouse]   - {issue}", file=sys.stderr)
        spark.stop()
        return 3
    print(
        f"[warehouse] terminé en {summary['build_seconds']}s — CSV {clean_bytes/1024:.1f} Ko "
        f"→ Parquet {parquet_bytes/1024:.1f} Ko (×{summary['storage']['compression_ratio_parquet_vs_csv']}) "
        f"· build validé {validation['checks_passed']}/{validation['checks_total']}",
        flush=True,
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
