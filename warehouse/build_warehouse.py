#!/usr/bin/env python3
"""Build the Parquet warehouse and run the analytical SQL queries.

Pipeline:
  1. Read cleaned CSV (Pig output, local directory or HDFS URI)
  2. Write a Parquet table partitioned by date (dt = yyyy-MM-dd)
  3. Write an aggregated machine_daily Parquet table
  4. Run warehouse/queries.sql (6 named queries) and save results
  5. Write data/artifacts/warehouse_summary.json and queries_results.json

Usage:
  spark-submit --master local[2] warehouse/build_warehouse.py \
      --input data/clean --warehouse data/warehouse \
      --artifacts data/artifacts --queries warehouse/queries.sql
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import json_safe_value, parse_sql_queries  # noqa: E402

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType  # noqa: E402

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

CLEAN_PARQUET_REL = "parquet/clean"
MACHINE_DAILY_REL = "parquet/machine_daily"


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

    query_results = []
    print(f"[warehouse] exécution des {len(queries)} requêtes…", flush=True)
    for q in queries:
        tq = time.perf_counter()
        df = spark.sql(q["sql"])
        rows = df.collect()
        elapsed_ms = round((time.perf_counter() - tq) * 1000, 1)
        columns = list(df.columns)
        data = [[json_safe_value(row[c]) for c in columns] for row in rows[:200]]
        query_results.append(
            {
                "name": q["name"],
                "title": q["title"],
                "description": q["description"],
                "columns": columns,
                "rows": data,
                "row_count": len(rows),
                "returned_rows": len(data),
                "elapsed_ms": elapsed_ms,
                "sql": q["sql"],
            }
        )
        print(f"[warehouse]   - {q['name']}: {len(rows)} ligne(s) en {elapsed_ms} ms", flush=True)

    clean_bytes = local_path_size(args.input)
    parquet_bytes = dir_size(clean_path)
    daily_bytes = dir_size(daily_path)

    summary = {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "build_seconds": round(time.time() - t0, 2),
        "source": {"input": args.input, "rows_clean": int(total_rows), "csv_bytes": int(clean_bytes)},
        "totals": {
            "measures": int(total_rows),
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
                "rows": int(total_rows),
                "partitions": partitions,
                "columns": ["machine_id", "event_time", "temperature", "vibration", "pression", "panne", "dt"],
                "size_bytes": int(parquet_bytes),
                "path": f"data/{CLEAN_PARQUET_REL}",
            },
            {
                "name": "machine_daily",
                "format": "Parquet",
                "layout": "agrégée machine × jour",
                "partitioned_by": None,
                "rows": int(daily_rows),
                "partitions": [],
                "columns": [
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
                ],
                "size_bytes": int(daily_bytes),
                "path": f"data/{MACHINE_DAILY_REL}",
            },
        ],
        "storage": {
            "clean_csv_bytes": int(clean_bytes),
            "clean_parquet_bytes": int(parquet_bytes),
            "machine_daily_bytes": int(daily_bytes),
            "compression_ratio_parquet_vs_csv": round(clean_bytes / parquet_bytes, 2) if parquet_bytes else 0.0,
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

    (artifacts / "warehouse_summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (artifacts / "queries_results.json").write_text(
        json.dumps(
            {
                "generated_at": summary["generated_at"],
                "source_rows": int(total_rows),
                "queries": query_results,
            },
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    print(
        f"[warehouse] terminé en {summary['build_seconds']}s — CSV {clean_bytes/1024:.1f} Ko "
        f"→ Parquet {parquet_bytes/1024:.1f} Ko (×{summary['storage']['compression_ratio_parquet_vs_csv']})",
        flush=True,
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
