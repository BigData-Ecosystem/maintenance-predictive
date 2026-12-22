#!/usr/bin/env python3
"""Benchmark CSV vs Parquet vs Parquet partitionné (Spark SQL).

For each storage layout the same two queries are executed (after a warm-up):
  - full_scan  : daily aggregation over all rows (measures, averages, failures)
  - filtered   : per-machine aggregation restricted to one day (dt = ...);
                 with partition pruning only one dt=... directory is read.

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

sys.path.insert(0, str(Path(__file__).resolve().parent))

from build_warehouse import CSV_SCHEMA, read_clean  # noqa: E402

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Benchmark CSV / Parquet / Parquet partitionné")
    p.add_argument("--input", default="/app/data/clean", help="CSV nettoyé")
    p.add_argument("--warehouse", default="/app/data/warehouse", help="dossier entrepôt")
    p.add_argument("--artifacts", default="/app/data/artifacts", help="dossier artefacts JSON")
    p.add_argument("--runs", type=int, default=3, help="nombre de mesures par requête (après warm-up)")
    p.add_argument("--log-level", default="WARN")
    return p.parse_args()


def dir_size(path: Path) -> int:
    if not path.exists():
        return 0
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def load_csv_df(spark: SparkSession, input_path: str) -> DataFrame:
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


def run_full_scan(spark: SparkSession, df: DataFrame) -> tuple[int, int]:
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


def run_filtered_day(spark: SparkSession, df: DataFrame, day: str) -> tuple[int, int]:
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


def time_runs(func, runs: int) -> dict:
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


def main() -> int:
    args = parse_args()
    t0 = time.time()
    runs = max(1, int(args.runs))
    warehouse = Path(args.warehouse)
    artifacts = Path(args.artifacts)
    artifacts.mkdir(parents=True, exist_ok=True)
    warehouse.mkdir(parents=True, exist_ok=True)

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

    results = []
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

    baseline = next(r for r in results if r["format"] == "csv")
    for r in results:
        r["speedup_full_scan_vs_csv"] = (
            round(baseline["full_scan"]["median_ms"] / r["full_scan"]["median_ms"], 2)
            if r["full_scan"]["median_ms"]
            else 0.0
        )
        r["speedup_filtered_vs_csv"] = (
            round(baseline["filtered_day"]["median_ms"] / r["filtered_day"]["median_ms"], 2)
            if r["filtered_day"]["median_ms"]
            else 0.0
        )
        r["storage_ratio_vs_csv"] = (
            round(r["storage_bytes"] / baseline["storage_bytes"], 3) if baseline["storage_bytes"] else 0.0
        )

    expected = {c["full_measures"] for c in checksums.values()}
    consistent = len(expected) == 1 and clean_df.select("machine_id").distinct().count() > 0
    benchmark = {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "benchmark_seconds": round(time.time() - t0, 2),
        "dataset": {
            "source": args.input,
            "rows": int(total_rows),
            "machines": int(machines),
            "days": dates,
            "filtered_dt": day,
        },
        "runs": runs,
        "formats": results,
        "checksums": checksums,
        "consistent_results": bool(consistent),
        "notes": [
            "Même machine Spark (local[2]), même session, warm-up puis mesures répétées.",
            "full_scan : agrégation quotidienne sur toutes les lignes.",
            "filtered_day : agrégation par machine restreinte à dt=%s ; le Parquet partitionné ne lit que le dossier dt=%s (partition pruning)." % (day, day),
            "Les temps incluent l'analyse Spark, la lecture des fichiers et la collecte des résultats.",
        ],
    }
    (artifacts / "benchmark.json").write_text(
        json.dumps(benchmark, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    print(
        f"[bench] terminé en {benchmark['benchmark_seconds']}s · résultats cohérents={consistent}",
        flush=True,
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
