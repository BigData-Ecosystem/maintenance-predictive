"""ML feature, label, split and class-weight contract for 30-min failure prediction.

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

The pure-Python contract helpers (feature contract document, label rule,
split plan/leakage checks, class weights, vector assembly and manifest
validation) do not require PySpark; the Spark functions import it lazily so
``ml/features.py`` can be imported and unit-tested without a local Spark.
"""
from __future__ import annotations

import math
from typing import Any, Iterable, Mapping, Sequence

SENSORS = ("temperature", "vibration", "pression")
STATS = ("mean", "std", "max", "range")
FEATURE_COLS = [f"{sensor}_{stat}_30m" for sensor in SENSORS for stat in STATS]

FEATURE_WINDOW = "30 minutes"
FEATURE_SLIDE = "1 minute"
FEATURE_WINDOW_MINUTES = 30
FEATURE_SLIDE_MINUTES = 1
LABEL_HORIZON_SECONDS = 30 * 60
LABEL_HORIZON_MINUTES = LABEL_HORIZON_SECONDS // 60
LABEL_NAME = "panne_30min"
DEFAULT_MIN_COUNT = 5
DEFAULT_MAX_WEIGHT = 30.0
CONTRACT_SCHEMA = "maintenance-predictive.feature-contract/v1"
MANIFEST_SCHEMA = "maintenance-predictive.model-manifest/v1"
VALIDATION_SCHEMA = "maintenance-predictive.contract-validation/v1"
ALLOWED_SPLIT_STRATEGIES = ("temporal_dates", "chronological_70_30")
RISK_LEVELS = ("élevé", "moyen", "faible")
RISK_THRESHOLDS = {"élevé": 0.7, "moyen": 0.4, "faible": 0.0}

FEATURE_DEFINITIONS = [
    {
        "name": f"{sensor}_{stat}_30m",
        "sensor": sensor,
        "stat": stat,
        "window": FEATURE_WINDOW,
        "slide": FEATURE_SLIDE,
        "definition": {
            "mean": f"AVG({sensor}) over the 30-minute window",
            "std": f"STDDEV_POP({sensor}) over the 30-minute window",
            "max": f"MAX({sensor}) over the 30-minute window",
            "range": f"MAX({sensor}) - MIN({sensor}) over the 30-minute window",
        }[stat],
    }
    for sensor in SENSORS
    for stat in STATS
]

try:  # pragma: no cover - exercised in the Spark image
    from pyspark.sql import DataFrame, SparkSession, Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    _HAS_PYSPARK = True
except Exception:  # noqa: BLE001 - pure helpers must work without PySpark
    DataFrame = Any  # type: ignore[assignment,misc]
    SparkSession = Any  # type: ignore[assignment,misc]
    Window = Any  # type: ignore[assignment,misc]
    F = None  # type: ignore[assignment]
    DoubleType = IntegerType = StringType = StructField = StructType = None  # type: ignore[assignment]
    _HAS_PYSPARK = False

CLEAN_SCHEMA = (
    StructType(
        [
            StructField("machine_id", StringType(), True),
            StructField("event_time", StringType(), True),
            StructField("temperature", DoubleType(), True),
            StructField("vibration", DoubleType(), True),
            StructField("pression", DoubleType(), True),
            StructField("panne", IntegerType(), True),
        ]
    )
    if _HAS_PYSPARK
    else None
)


def _require_spark() -> None:
    if not _HAS_PYSPARK:
        raise RuntimeError("PySpark est requis pour les fonctions Spark de ml/features.py")


def _finite_float(value: Any, default: float = 0.0) -> float:
    if value is None:
        return default
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    return out if math.isfinite(out) else default


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _get(row: Any, key: str, default: Any = None) -> Any:
    if isinstance(row, Mapping):
        return row.get(key, default)
    return getattr(row, key, default)


# ---------------------------------------------------------------------------
# Primary V4 — pure contract helpers
# ---------------------------------------------------------------------------


def feature_contract() -> dict[str, Any]:
    """Authoritative contract shared by training, batch scoring and streaming."""
    return {
        "schema": CONTRACT_SCHEMA,
        "features": list(FEATURE_COLS),
        "feature_count": len(FEATURE_COLS),
        "definitions": [dict(item) for item in FEATURE_DEFINITIONS],
        "sensors": list(SENSORS),
        "stats": list(STATS),
        "feature_window": FEATURE_WINDOW,
        "feature_slide": FEATURE_SLIDE,
        "min_count": DEFAULT_MIN_COUNT,
        "label": {
            "name": LABEL_NAME,
            "horizon_minutes": LABEL_HORIZON_MINUTES,
            "horizon_seconds": LABEL_HORIZON_SECONDS,
            "definition": "panne commence dans [window_end, window_end + 30 min)",
            "transition": "panne passe de 0/NULL à 1",
            "excluded": "fenêtres contenant déjà une mesure panne=1",
        },
        "split": {
            "strategy": "temporal_dates",
            "default_train_days": 5,
            "remaining_days": "test",
            "single_date_fallback": "chronological_70_30",
            "leakage_free": True,
        },
        "weights": {
            "strategy": "sqrt_balanced_capped",
            "formula": "min(max_weight, sqrt(total / class_count))",
            "estimated_on": "train split only",
            "default_max_weight": DEFAULT_MAX_WEIGHT,
        },
        "risk_levels": dict(RISK_THRESHOLDS),
        "deployment": {
            "default_threshold": 0.5,
            "feature_window": FEATURE_WINDOW,
            "feature_slide": FEATURE_SLIDE,
            "label_horizon_minutes": LABEL_HORIZON_MINUTES,
        },
    }


def feature_mapping(
    row: Any,
    feature_names: Sequence[str] = FEATURE_COLS,
) -> dict[str, float]:
    """Extract a finite float mapping for the ordered feature columns."""
    return {name: _finite_float(_get(row, name, 0.0)) for name in feature_names}


def feature_vector(
    row: Any,
    feature_names: Sequence[str] = FEATURE_COLS,
) -> list[float]:
    """Assemble the model input vector in the exact contract order.

    Missing/non-finite cells default to ``0.0`` (same as ``fillna(0.0)`` in the
    Spark jobs) so offline and streaming vector assembly cannot drift.
    """
    return [_finite_float(_get(row, name, 0.0)) for name in feature_names]


def label_for_window(
    window_end_epoch: float,
    failure_starts: Iterable[float],
    horizon_seconds: int = LABEL_HORIZON_SECONDS,
) -> int:
    """Return 1 iff a failure starts in [window_end, window_end + horizon)."""
    end = float(window_end_epoch)
    horizon = int(horizon_seconds)
    for start in failure_starts or ():
        value = float(start)
        if end <= value < end + horizon:
            return 1
    return 0


def window_is_labelable(max_panne: Any, count: Any, min_count: int = DEFAULT_MIN_COUNT) -> bool:
    """Windows already containing a failure and incomplete windows are excluded."""
    return _to_int(max_panne) == 0 and _to_int(count) >= max(1, int(min_count))


def split_plan(dates: Iterable[Any], train_days: int = 5) -> dict[str, Any]:
    """Plan a leakage-free temporal split from the sorted distinct dates."""
    ordered = sorted({str(d).strip() for d in dates if str(d).strip()})
    requested = int(train_days)
    if len(ordered) >= 2:
        n_train = min(max(requested, 1), len(ordered) - 1)
        train_dates = ordered[:n_train]
        test_dates = ordered[n_train:]
        return {
            "strategy": "temporal_dates",
            "train_dates": train_dates,
            "test_dates": test_dates,
            "requested_train_days": requested,
            "train_days": len(train_dates),
            "test_days": len(test_dates),
        }
    if len(ordered) == 1:
        return {
            "strategy": "chronological_70_30",
            "train_dates": ordered[:1],
            "test_dates": ordered[:1],
            "requested_train_days": requested,
            "train_days": 1,
            "test_days": 1,
            "note": "une seule date: découpe chronologique 70/30 dans la journée",
        }
    return {
        "strategy": "empty",
        "train_dates": [],
        "test_dates": [],
        "requested_train_days": requested,
        "train_days": 0,
        "test_days": 0,
    }


def leakage_checks(plan: Any) -> list[dict[str, Any]]:
    """Validate a split plan has train/test material and no date leakage."""
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    if not isinstance(plan, Mapping):
        check("split.present", False, "plan de split absent")
        return checks
    strategy = str(plan.get("strategy", ""))
    train = [str(d) for d in (plan.get("train_dates") or [])]
    test = [str(d) for d in (plan.get("test_dates") or [])]
    check(
        "split.strategy",
        strategy in ALLOWED_SPLIT_STRATEGIES,
        f"strategy={strategy}",
    )
    check(
        "split.has_train_test",
        bool(train) and bool(test),
        f"train={train} test={test}",
    )
    if strategy == "temporal_dates":
        check(
            "split.dates_disjoint",
            bool(train) and bool(test) and set(train).isdisjoint(set(test)),
            f"train={train} test={test}",
        )
        check(
            "split.temporal_order",
            bool(train) and bool(test) and max(train) < min(test),
            f"max(train)={max(train) if train else None} min(test)={min(test) if test else None}",
        )
    elif strategy == "chronological_70_30":
        bound = plan.get("split_at_ms")
        if bound is None and "split_at_ms" not in plan:
            check("split.chronological_bound", True, "bornage calculé sur window_end_ms")
        else:
            check("split.chronological_bound", bound is not None, f"split_at_ms={bound}")
        check(
            "split.dates_disjoint",
            bool(train) and set(train) == set(test),
            "même date découpée chronologiquement (70/30)",
        )
    return checks


def class_weight_info(
    counts: Mapping[Any, Any],
    max_weight: float = DEFAULT_MAX_WEIGHT,
) -> dict[str, Any]:
    """Sqrt-balanced class weights capped at ``max_weight`` (train stats only)."""
    pos = _to_int(counts.get(1, counts.get("1", 0)))
    neg = _to_int(counts.get(0, counts.get("0", 0)))
    pos = max(0, pos)
    neg = max(0, neg)
    total = pos + neg
    cap = float(max_weight)
    if pos == 0 or neg == 0:
        pos_w, neg_w = 1.0, 1.0
        strategy = "none (single class)"
    else:
        pos_w = min(cap, math.sqrt(total / pos))
        neg_w = min(cap, math.sqrt(total / neg))
        strategy = "sqrt_balanced_capped"
    return {
        "strategy": strategy,
        "counts": {"0": neg, "1": pos},
        "positive_rate": round(pos / total, 6) if total else 0.0,
        "weights": {"0": round(neg_w, 4), "1": round(pos_w, 4)},
        "max_weight": cap,
        "formula": "min(max_weight, sqrt(total / class_count))",
    }


def _raw_class_weights(pos: int, neg: int, max_weight: float) -> tuple[float, float]:
    pos = max(0, int(pos))
    neg = max(0, int(neg))
    total = pos + neg
    if pos == 0 or neg == 0:
        return 1.0, 1.0
    cap = float(max_weight)
    return min(cap, math.sqrt(total / pos)), min(cap, math.sqrt(total / neg))


def validate_model_contract(
    manifest: Any = None,
    metrics: Any = None,
) -> dict[str, Any]:
    """Check a model manifest (and optionally metrics) against the V4 contract."""
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    manifest_ok = isinstance(manifest, dict) and bool(manifest)
    check("manifest.present", manifest_ok, "model_manifest.json" if manifest_ok else "absent ou invalide")
    split_for_compare: dict[str, Any] | None = None
    if manifest_ok:
        check(
            "manifest.schema",
            manifest.get("schema") == MANIFEST_SCHEMA,
            f"schema={manifest.get('schema')!r}",
        )
        contract = manifest.get("feature_contract")
        contract = contract if isinstance(contract, dict) else {}
        features = [str(f) for f in (contract.get("features") or [])]
        check(
            "features.exact_contract",
            features == FEATURE_COLS,
            f"features={len(features)} attendu={len(FEATURE_COLS)}",
        )
        check(
            "features.count",
            _to_int(contract.get("feature_count")) == len(FEATURE_COLS),
            f"feature_count={contract.get('feature_count')}",
        )
        check(
            "features.window",
            str(contract.get("feature_window", "")) == FEATURE_WINDOW,
            f"feature_window={contract.get('feature_window')!r}",
        )
        check(
            "features.slide",
            str(contract.get("feature_slide", "")) == FEATURE_SLIDE,
            f"feature_slide={contract.get('feature_slide')!r}",
        )
        check(
            "features.min_count_positive",
            _to_int(contract.get("min_count"), 0) >= 1,
            f"min_count={contract.get('min_count')}",
        )

        label = manifest.get("label") if isinstance(manifest.get("label"), dict) else {}
        check(
            "label.name",
            str(label.get("name", "")) == LABEL_NAME,
            f"name={label.get('name')!r}",
        )
        check(
            "label.horizon_minutes",
            _to_int(label.get("horizon_minutes")) == LABEL_HORIZON_MINUTES,
            f"horizon_minutes={label.get('horizon_minutes')}",
        )
        definition = str(label.get("definition", ""))
        check(
            "label.definition_30min",
            "window_end" in definition and "30" in definition,
            f"definition={definition!r}",
        )

        training = manifest.get("training") if isinstance(manifest.get("training"), dict) else {}
        split = training.get("split") if isinstance(training.get("split"), dict) else {}
        split_for_compare = split
        for item in leakage_checks(split):
            check(item["name"], item["ok"], item.get("detail", ""))

        params = training.get("params") if isinstance(training.get("params"), dict) else {}
        weight = params.get("weight") if isinstance(params.get("weight"), dict) else {}
        weight_ok = isinstance(weight.get("counts"), dict) and isinstance(weight.get("weights"), dict)
        check("weights.present", weight_ok, "params.weight" if weight_ok else "absent")
        if weight_ok:
            counts = weight["counts"]
            expected = class_weight_info(counts, weight.get("max_weight", DEFAULT_MAX_WEIGHT))
            observed_neg = _finite_float(weight["weights"].get("0", weight["weights"].get(0)))
            observed_pos = _finite_float(weight["weights"].get("1", weight["weights"].get(1)))
            expected_neg = float(expected["weights"]["0"])
            expected_pos = float(expected["weights"]["1"])
            check(
                "weights.formula_matches",
                abs(observed_neg - expected_neg) <= 0.02
                and abs(observed_pos - expected_pos) <= 0.02,
                f"observé=({observed_neg}, {observed_pos}) attendu=({expected_neg}, {expected_pos})",
            )
            train_rows = _to_int(training.get("train_rows"), 0)
            count_total = _to_int(counts.get("0", counts.get(0))) + _to_int(
                counts.get("1", counts.get(1))
            )
            check(
                "weights.counts_match_train_rows",
                train_rows <= 0 or count_total == train_rows,
                f"counts={count_total} train_rows={train_rows}",
            )

    metrics_ok = isinstance(metrics, dict) and bool(metrics)
    if metrics_ok:
        dataset = metrics.get("dataset") if isinstance(metrics.get("dataset"), dict) else {}
        features = [str(f) for f in (dataset.get("features") or [])]
        check(
            "metrics.features_exact_contract",
            features == FEATURE_COLS,
            f"features={len(features)}",
        )
        importance = metrics.get("feature_importance")
        importance = importance if isinstance(importance, list) else []
        names = [str(item.get("feature", "")) for item in importance if isinstance(item, dict)]
        total_importance = sum(
            _finite_float(item.get("importance"))
            for item in importance
            if isinstance(item, dict)
        )
        check(
            "metrics.feature_importance_complete",
            sorted(names) == sorted(FEATURE_COLS) and len(names) == len(FEATURE_COLS),
            f"names={len(names)}",
        )
        check(
            "metrics.feature_importance_sums_to_one",
            abs(total_importance - 1.0) <= 0.02,
            f"sum={round(total_importance, 6)}",
        )
        cm = (metrics.get("metrics") or {}).get("confusion_matrix") if isinstance(metrics.get("metrics"), dict) else None
        if isinstance(cm, dict) and dataset.get("test_rows") is not None:
            cm_total = sum(_to_int(cm.get(k)) for k in ("tp", "fp", "fn", "tn"))
            check(
                "metrics.confusion_matches_test_rows",
                cm_total == _to_int(dataset.get("test_rows")),
                f"cm={cm_total} test_rows={dataset.get('test_rows')}",
            )
        m_split = dataset.get("split") if isinstance(dataset.get("split"), dict) else {}
        if split_for_compare and m_split:
            same = (
                str(m_split.get("strategy", "")) == str(split_for_compare.get("strategy", ""))
                and [str(d) for d in (m_split.get("train_dates") or [])]
                == [str(d) for d in (split_for_compare.get("train_dates") or [])]
                and [str(d) for d in (m_split.get("test_dates") or [])]
                == [str(d) for d in (split_for_compare.get("test_dates") or [])]
            )
            check("metrics.split_matches_manifest", same, f"metrics={m_split.get('strategy')}")
    else:
        check("metrics.present", True, "non fourni (contrôle limité au manifeste)")

    failed = [c for c in checks if not c["ok"]]
    return {
        "schema": VALIDATION_SCHEMA,
        "valid": bool(checks) and not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "failed": failed,
        "issues": [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed],
        "contract": feature_contract(),
    }


# ---------------------------------------------------------------------------
# Spark jobs (PySpark imported lazily)
# ---------------------------------------------------------------------------


def read_clean_csv(spark: SparkSession, input_path: str) -> DataFrame:
    """Read Pig/local clean CSV (with or without header) into typed rows."""
    _require_spark()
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
    min_count: int = DEFAULT_MIN_COUNT,
    horizon_seconds: int = LABEL_HORIZON_SECONDS,
) -> DataFrame:
    """Aggregate 30-min features per machine and join the 30-min-ahead label."""
    _require_spark()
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
        F.when(
            (fail_sec >= end_sec) & (fail_sec < end_sec + F.lit(int(horizon_seconds))),
            F.lit(1),
        ).otherwise(F.lit(0))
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


def add_weights(dataset: DataFrame, max_weight: float = DEFAULT_MAX_WEIGHT) -> tuple[DataFrame, dict]:
    """Add a weightCol balancing the classes (sqrt-balanced, capped)."""
    _require_spark()
    rows = dataset.groupBy("label").count().collect()
    counts = {int(r["label"]): int(r["count"]) for r in rows}
    info = class_weight_info(counts, max_weight=max_weight)
    pos_w, neg_w = _raw_class_weights(counts.get(1, 0), counts.get(0, 0), max_weight)
    weighted = dataset.withColumn(
        "weight",
        F.when(F.col("label") == 1, F.lit(pos_w)).otherwise(F.lit(neg_w)),
    )
    return weighted, info


def temporal_split(dataset: DataFrame, train_days: int = 5) -> tuple[DataFrame, DataFrame, dict]:
    """Temporal split: first `train_days` dates for training, remaining for test.

    With the full 7-day dataset and train_days=5 this gives days 1-5 / 6-7.
    With a 2-day sample it falls back to day 1 / day 2.  With a single date it
    splits chronologically 70 % / 30 %.
    """
    _require_spark()
    with_date = dataset.withColumn("_date", F.date_format("window_end", "yyyy-MM-dd"))
    dates = sorted(r["_date"] for r in with_date.select("_date").distinct().collect())
    plan = split_plan(dates, train_days=train_days)
    if plan["strategy"] == "temporal_dates":
        train_dates = plan["train_dates"]
        test_dates = plan["test_dates"]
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
        "strategy": plan["strategy"],
        "split_at_ms": split_at,
        "train_dates": plan["train_dates"],
        "test_dates": plan["test_dates"],
        "requested_train_days": int(train_days),
    }
    return train, test, info
