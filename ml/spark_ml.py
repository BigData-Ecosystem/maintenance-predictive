#!/usr/bin/env python3
"""Spark MLlib training + evaluation for 30-minute-ahead failure prediction.

Pipeline:
  1. Read cleaned measurements (Pig output or local clean CSV)
  2. 30-minute sliding windows (slide 1 min) per machine -> 12 features
     (mean, std, max, range for temperature, vibration, pression)
  3. Label = 1 if a failure starts in [window_end, window_end + 30 min)
     Windows already containing a failure are excluded.
  4. Temporal split (days 1-5 train / days 6-7 test on the full dataset)
  5. Weighted RandomForestClassifier (Spark MLlib)
  6. Evaluation: accuracy, precision, recall, F1, ROC/PR AUC, confusion matrix,
     threshold table, feature importances
  7. Save model to --model-path, metrics and predictions artifacts

Usage:
  spark-submit --master local[2] ml/spark_ml.py \
      --input data/clean --model-path models/random_forest \
      --artifacts data/artifacts --train-days 5 --trees 100 --max-depth 8
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.classification import RandomForestClassifier  # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator  # noqa: E402
from pyspark.ml.feature import VectorAssembler  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType  # noqa: E402

from features import (  # noqa: E402
    FEATURE_COLS,
    FEATURE_SLIDE,
    FEATURE_WINDOW,
    LABEL_HORIZON_SECONDS,
    add_weights,
    build_feature_dataset,
    feature_contract,
    read_clean_csv,
    temporal_split,
    validate_model_contract,
)
from model_manifest import write_model_manifest  # noqa: E402
from postprocess import classification_metrics, risk_level, summarize_predictions  # noqa: E402

THRESHOLDS = (0.2, 0.3, 0.5, 0.7)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Spark MLlib — prédiction de panne à 30 minutes")
    p.add_argument("--input", default="data/clean", help="CSV nettoyé (fichier, dossier ou URI HDFS)")
    p.add_argument("--model-path", default="models/random_forest")
    p.add_argument("--artifacts", default="data/artifacts")
    p.add_argument("--train-days", type=int, default=5, help="premiers jours pour l'entraînement")
    p.add_argument("--trees", type=int, default=100)
    p.add_argument("--max-depth", type=int, default=8)
    p.add_argument("--max-bins", type=int, default=64)
    p.add_argument("--min-count", type=int, default=5, help="mesures minimales par fenêtre 30 min")
    p.add_argument("--max-weight", type=float, default=30.0)
    p.add_argument("--top-predictions", type=int, default=200)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--log-level", default="WARN")
    return p.parse_args()


def delete_hadoop_path(spark: SparkSession, path: str) -> None:
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(hpath):
        fs.delete(hpath, True)


def aggregate_counts(df, probability_col: str, thresholds) -> dict:
    """Compute TP/FP/FN/TN for the default prediction and each probability threshold."""
    conds = [("default", None)] + [(f"t_{t}", float(t)) for t in thresholds]
    exprs = []
    for name, threshold in conds:
        if threshold is None:
            positive = F.col("prediction") == 1
        else:
            positive = F.col(probability_col) >= F.lit(threshold)
        exprs.extend(
            [
                F.sum(F.when(positive & (F.col("label") == 1), 1).otherwise(0)).alias(f"{name}__tp"),
                F.sum(F.when(positive & (F.col("label") == 0), 1).otherwise(0)).alias(f"{name}__fp"),
                F.sum(F.when(~positive & (F.col("label") == 1), 1).otherwise(0)).alias(f"{name}__fn"),
                F.sum(F.when(~positive & (F.col("label") == 0), 1).otherwise(0)).alias(f"{name}__tn"),
            ]
        )
    row = df.agg(*exprs).collect()[0].asDict()
    out = {}
    for name, _ in conds:
        out[name] = {k: int(row[f"{name}__{k}"] or 0) for k in ("tp", "fp", "fn", "tn")}
    return out


def main() -> int:
    args = parse_args()
    t0 = time.time()
    artifacts_dir = Path(args.artifacts)
    artifacts_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.appName("MaintenancePredictiveML")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(args.log_level)
    print(f"[ml] lecture des données nettoyées: {args.input}", flush=True)
    clean_df = read_clean_csv(spark, args.input)
    source_rows = clean_df.count()
    clean_df = clean_df.cache()
    print(f"[ml] {source_rows:,} mesures propres chargées", flush=True)

    dataset = build_feature_dataset(clean_df, min_count=args.min_count)
    dataset = dataset.cache()
    total_windows = dataset.count()
    total_positives = dataset.filter(F.col("label") == 1).count()
    print(f"[ml] {total_windows:,} fenêtres 30 min · {total_positives:,} positives", flush=True)

    raw_train, test_df, split_info = temporal_split(dataset, train_days=args.train_days)
    # Class weights are estimated on the training split only (no leakage).
    weighted_train, weight_info = add_weights(raw_train, max_weight=args.max_weight)
    train_df = weighted_train.cache()
    test_df = test_df.cache()
    train_rows = train_df.count()
    test_rows = test_df.count()
    train_pos = train_df.filter(F.col("label") == 1).count()
    test_pos = test_df.filter(F.col("label") == 1).count()
    print(
        f"[ml] split {split_info['strategy']} — train={train_rows:,} ({train_pos:,} pos) "
        f"test={test_rows:,} ({test_pos:,} pos)",
        flush=True,
    )
    if train_rows == 0 or test_rows == 0 or train_pos == 0 or test_pos == 0:
        print("[ml] ERREUR: jeu d'entraînement ou de test vide / sans positifs", file=sys.stderr)
        return 2

    assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features", handleInvalid="skip")
    rf = RandomForestClassifier(
        labelCol="label",
        featuresCol="features",
        weightCol="weight",
        numTrees=args.trees,
        maxDepth=args.max_depth,
        maxBins=args.max_bins,
        impurity="gini",
        featureSubsetStrategy="sqrt",
        seed=args.seed,
    )
    pipeline = Pipeline(stages=[assembler, rf])
    print(f"[ml] entraînement RandomForest ({args.trees} arbres, profondeur {args.max_depth})…", flush=True)
    model = pipeline.fit(train_df)

    # Persist the PipelineModel (VectorAssembler + RandomForest)
    delete_hadoop_path(spark, args.model_path)
    model.write().overwrite().save(args.model_path)
    print(f"[ml] modèle sauvegardé: {args.model_path}", flush=True)

    predictions = model.transform(test_df).cache()
    prob_udf = F.udf(lambda v: float(v[1]) if v is not None and len(v) > 1 else 0.0, DoubleType())
    eval_df = predictions.select(
        "machine_id",
        "window_start",
        "window_end",
        "window_start_ms",
        "window_end_ms",
        "count",
        "label",
        "prediction",
        prob_udf(F.col("probability")).alias("probability"),
    ).cache()

    roc_eval = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    pr_eval = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"
    )
    auc_roc = float(roc_eval.evaluate(predictions))
    auc_pr = float(pr_eval.evaluate(predictions))

    counts = aggregate_counts(eval_df, "probability", THRESHOLDS)
    base = classification_metrics(**counts["default"])
    threshold_rows = []
    for t in THRESHOLDS:
        m = classification_metrics(**counts[f"t_{t}"])
        threshold_rows.append({"threshold": t, **m})

    rf_model = model.stages[-1]
    importances = [float(x) for x in rf_model.featureImportances.toArray().tolist()]
    feature_importance = sorted(
        [{"feature": name, "importance": round(imp, 6)} for name, imp in zip(FEATURE_COLS, importances)],
        key=lambda x: x["importance"],
        reverse=True,
    )

    # Top-risk test windows for the dashboard / API
    def fmt_ts(col):
        return F.date_format(col, "yyyy-MM-dd HH:mm:ss")

    top_rows = (
        eval_df.orderBy(F.col("probability").desc(), F.col("window_end").desc())
        .limit(args.top_predictions)
        .collect()
    )
    predictions_out = []
    for r in top_rows:
        prob = round(float(r["probability"]), 4)
        predictions_out.append(
            {
                "key": f"{r['machine_id']}#{int(r['window_end_ms'])}",
                "machine_id": r["machine_id"],
                "window_start": r["window_start"].strftime("%Y-%m-%d %H:%M:%S"),
                "window_end": r["window_end"].strftime("%Y-%m-%d %H:%M:%S"),
                "probability": prob,
                "prediction": int(r["prediction"]),
                "actual_label": int(r["label"]),
                "risk_level": risk_level(prob),
                "count": int(r["count"]),
                "source": "spark-mllib-offline",
            }
        )
    pred_summary = summarize_predictions(predictions_out)

    metrics = {
        "model": "RandomForestClassifier (Spark MLlib)",
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "training_seconds": round(time.time() - t0, 2),
        "dataset": {
            "source_rows_clean": int(source_rows),
            "feature_windows": int(total_windows),
            "feature_positives": int(total_positives),
            "train_rows": int(train_rows),
            "test_rows": int(test_rows),
            "train_positives": int(train_pos),
            "test_positives": int(test_pos),
            "train_positive_rate": round(train_pos / train_rows, 6),
            "test_positive_rate": round(test_pos / test_rows, 6),
            "split": split_info,
            "features": FEATURE_COLS,
        },
        "label": {
            "name": "panne_30min",
            "definition": "panne commence dans [window_end, window_end + 30 min)",
            "horizon_minutes": LABEL_HORIZON_SECONDS // 60,
            "excluded": "fenêtres contenant déjà une mesure panne=1",
        },
        "params": {
            "numTrees": args.trees,
            "maxDepth": args.max_depth,
            "maxBins": args.max_bins,
            "seed": args.seed,
            "featureWindow": FEATURE_WINDOW,
            "featureSlide": FEATURE_SLIDE,
            "minCount": args.min_count,
            "weight": weight_info,
        },
        "metrics": {
            "accuracy": base["accuracy"],
            "precision": base["precision"],
            "recall": base["recall"],
            "f1": base["f1"],
            "specificity": base["specificity"],
            "auc_roc": round(auc_roc, 6),
            "auc_pr": round(auc_pr, 6),
            "confusion_matrix": {
                "tp": base["tp"],
                "fp": base["fp"],
                "fn": base["fn"],
                "tn": base["tn"],
            },
        },
        "thresholds": threshold_rows,
        "feature_importance": feature_importance,
        "predictions_summary": pred_summary,
    }

    (artifacts_dir / "model_metrics.json").write_text(
        json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (artifacts_dir / "predictions.json").write_text(
        json.dumps(predictions_out, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    manifest, manifest_path = write_model_manifest(metrics, args.model_path, artifacts_dir)
    print(
        f"[ml] manifeste modèle persisté: {manifest_path} "
        f"(model={manifest['model']['kind']}, features={manifest['feature_contract']['feature_count']})",
        flush=True,
    )
    validation = validate_model_contract(manifest, metrics)
    (artifacts_dir / "model_contract_validation.json").write_text(
        json.dumps(validation, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    if not validation["valid"]:
        print(
            f"[ml] ERREUR: contrat de features invalide ({len(validation['issues'])} problème(s))",
            file=sys.stderr,
        )
        for issue in validation["issues"]:
            print(f"[ml]   - {issue}", file=sys.stderr)
        spark.stop()
        return 3
    print(
        f"[ml] contrat validé: {validation['checks_passed']}/{validation['checks_total']} contrôles "
        f"· contrat={feature_contract()['schema']}",
        flush=True,
    )
    print(
        f"[ml] terminé en {metrics['training_seconds']}s — AUC ROC={auc_roc:.4f} AUC PR={auc_pr:.4f} "
        f"acc={base['accuracy']:.3f} recall={base['recall']:.3f} precision={base['precision']:.3f}",
        flush=True,
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
