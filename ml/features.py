"""Spark MLlib feature engineering for 30-minute-ahead failure prediction.

Features (identical names and definitions to the streaming job so a model
trained here can be applied in Spark Structured Streaming):

For each sensor in temperature, vibration, pression, over a 30-minute sliding
window (slide 1 minute) on the cleaned 10-second measurements:
  {sensor}_mean_30m, {sensor}_std_30m, {sensor}_max_30m, {sensor}_range_30m
where range = max - min (compatible with streaming "update mode" output).

Label (30-minute-ahead failure):
  label = 1 iff a failure episode starts in [window_end, window_end + 30 min)
  (panne passes from 0/NULL to 1).  Windows containing any panne=1 row are
  excluded so the model only learns from pre-failure states.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

SENSORS = ("temperature", "vibration", "pression")
STATS = ("mean", "std", "max", "range")
FEATURE_COLS = [f"{sensor}_{stat}_30m" for sensor in SENSORS for stat in STATS]

FEATURE_WINDOW = "30 minutes"
FEATURE_SLIDE = "1 minute"
LABEL_HORIZON_SECONDS = 30 * 60

CLEAN_SCHEMA = StructType(
    [
        StructField("machine_id", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("vibration", DoubleType(), True),
        StructField("pression", DoubleType(), True),
        StructField("panne", IntegerType(), True),
    ]
)


def read_clean_csv(spark: SparkSession, input_path: str) -> DataFrame:
    """Read Pig/local clean CSV (with or without header) into typed rows."""
    raw = (
        spark.read.format("csv")
        .option("header", "false")
        .option("mode", "PERMISSIVE")
        .option("emptyValue", "")
        .schema(CLEAN_SCHEMA)
        .load(input_path)
    )
    parsed = (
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
        .select("machine_id", "event_ts", "temperature", "vibration", "pression", "panne")
    )
    return parsed


def build_feature_dataset(
    clean_df: DataFrame,
    min_count: int = 5,
    horizon_seconds: int = LABEL_HORIZON_SECONDS,
) -> DataFrame:
    """Aggregate 30-min features per machine and join the 30-min-ahead label."""
    agg_exprs = []
    for sensor in SENSORS:
        col = F.col(sensor)
        agg_exprs.extend(
            [
                F.avg(col).alias(f"{sensor}_mean_30m"),
                F.stddev_pop(col).alias(f"{sensor}_std_30m"),
                F.max(col).alias(f"{sensor}_max_30m"),
                (F.max(col) - F.min(col)).alias(f"{sensor}_range_30m"),
            ]
        )
    agg_exprs.append(F.count("*").alias("count"))

    windowed = (
        clean_df.withColumn("_event_ts", F.col("event_ts"))
        .groupBy("machine_id", F.window("_event_ts", FEATURE_WINDOW, FEATURE_SLIDE))
        .agg(*agg_exprs, F.max("panne").alias("_max_panne"))
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .drop("window")
    )

    # Failure starts: panne transitions from 0/NULL to 1 (ordered per machine)
    per_machine = Window.partitionBy("machine_id").orderBy(F.col("event_ts"))
    prev_panne = F.lag("panne").over(per_machine)
    fail_starts = (
        clean_df.withColumn("_prev_panne", prev_panne)
        .filter(
            (F.col("panne") == 1)
            & (F.col("_prev_panne").isNull() | (F.col("_prev_panne") == 0))
        )
        .select("machine_id", F.col("event_ts").alias("_fail_ts"))
    )

    joined = windowed.join(fail_starts, on="machine_id", how="left")
    end_sec = F.unix_timestamp("window_end")
    fail_sec = F.unix_timestamp("_fail_ts")
    candidate = (
        F.when((fail_sec >= end_sec) & (fail_sec < end_sec + F.lit(int(horizon_seconds))), F.lit(1))
        .otherwise(F.lit(0))
    )
    joined = joined.withColumn("_label_candidate", candidate)

    bounds = clean_df.agg(
        F.min("event_ts").alias("first_ts"), F.max("event_ts").alias("last_ts")
    ).collect()[0]
    first_ts, last_ts = bounds["first_ts"], bounds["last_ts"]

    group_cols = ["machine_id", "window_start", "window_end", "count"] + FEATURE_COLS
    dataset = (
        joined.groupBy(*group_cols)
        .agg(F.max("_max_panne").alias("_max_panne"), F.max("_label_candidate").alias("label"))
        .filter(
            (F.col("_max_panne") == 0)
            & (F.col("count") >= int(min_count))
            # only complete 30-min lookbacks and windows ending before the last measurement
            & (F.col("window_start") >= F.lit(first_ts))
            & (F.col("window_end") <= F.lit(last_ts))
        )
        .drop("_max_panne")
        .fillna(0.0, subset=FEATURE_COLS)
        .withColumn("label", F.col("label").cast("int"))
        .withColumn("window_start_ms", (F.unix_timestamp("window_start") * 1000).cast("long"))
        .withColumn("window_end_ms", (F.unix_timestamp("window_end") * 1000).cast("long"))
        .select(
            "machine_id",
            "window_start",
            "window_end",
            "window_start_ms",
            "window_end_ms",
            "count",
            *FEATURE_COLS,
            "label",
        )
    )
    return dataset


def add_weights(dataset: DataFrame, max_weight: float = 20.0) -> tuple[DataFrame, dict]:
    """Add a weightCol balancing the classes (sqrt-balanced, capped)."""
    rows = dataset.groupBy("label").count().collect()
    counts = {int(r["label"]): int(r["count"]) for r in rows}
    pos = counts.get(1, 0)
    neg = counts.get(0, 0)
    total = pos + neg
    if pos == 0 or neg == 0:
        pos_w, neg_w = 1.0, 1.0
        strategy = "none (single class)"
    else:
        import math

        pos_w = min(float(max_weight), math.sqrt(total / pos))
        neg_w = min(float(max_weight), math.sqrt(total / neg))
        strategy = "sqrt_balanced_capped"
    weighted = dataset.withColumn(
        "weight",
        F.when(F.col("label") == 1, F.lit(pos_w)).otherwise(F.lit(neg_w)),
    )
    info = {
        "strategy": strategy,
        "counts": {"0": neg, "1": pos},
        "positive_rate": round(pos / total, 6) if total else 0.0,
        "weights": {"0": round(neg_w, 4), "1": round(pos_w, 4)},
        "max_weight": float(max_weight),
    }
    return weighted, info


def temporal_split(dataset: DataFrame, train_days: int = 5) -> tuple[DataFrame, DataFrame, dict]:
    """Temporal split: first `train_days` dates for training, remaining for test.

    With the full 7-day dataset and train_days=5 this gives days 1-5 / 6-7.
    With a 2-day sample it falls back to day 1 / day 2.  With a single date it
    splits chronologically 70 % / 30 %.
    """
    with_date = dataset.withColumn("_date", F.date_format("window_end", "yyyy-MM-dd"))
    dates = sorted(r["_date"] for r in with_date.select("_date").distinct().collect())
    if len(dates) >= 2:
        n_train = min(max(int(train_days), 1), len(dates) - 1)
        train_dates = dates[:n_train]
        test_dates = dates[n_train:]
        train = with_date.filter(F.col("_date").isin(train_dates)).drop("_date")
        test = with_date.filter(F.col("_date").isin(test_dates)).drop("_date")
        info = {
            "strategy": "temporal_dates",
            "train_dates": train_dates,
            "test_dates": test_dates,
            "requested_train_days": int(train_days),
        }
        return train, test, info

    bounds = with_date.agg(
        F.min("window_end_ms").alias("lo"), F.max("window_end_ms").alias("hi")
    ).collect()[0]
    lo = int(bounds["lo"] or 0)
    hi = int(bounds["hi"] or 0)
    split_at = lo + int((hi - lo) * 0.7)
    train = with_date.filter(F.col("window_end_ms") <= split_at).drop("_date")
    test = with_date.filter(F.col("window_end_ms") > split_at).drop("_date")
    info = {
        "strategy": "chronological_70_30",
        "split_at_ms": split_at,
        "train_dates": dates[:1],
        "test_dates": dates[:1],
        "requested_train_days": int(train_days),
    }
    return train, test, info
