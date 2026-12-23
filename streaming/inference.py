"""Streaming inference helpers: manifest gate, vector assembly, scoring, risk levels.

Pure-Python helpers are shared by ``streaming/spark_streaming.py``, the API
router (``/api/stream/predictions``) and parity tests.  PySpark is imported
lazily inside ``load_model`` and ``score_batch`` so the module works without a
local Spark installation.
"""
from __future__ import annotations

import json
import math
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
STREAM_DIR = Path(__file__).resolve().parent
if str(STREAM_DIR) not in sys.path:
    sys.path.insert(0, str(STREAM_DIR))

from ml import features as ml_features  # noqa: E402
from hbase_writer import hbase_row_key, iso_from_value  # noqa: E402

FEATURE_COLS = list(ml_features.FEATURE_COLS)
FEATURE_WINDOW = ml_features.FEATURE_WINDOW
FEATURE_SLIDE = ml_features.FEATURE_SLIDE
RISK_LEVELS = ("élevé", "moyen", "faible")
RISK_THRESHOLDS = dict(ml_features.RISK_THRESHOLDS)
DEFAULT_THRESHOLD = 0.5
INFERENCE_SCHEMA = "maintenance-predictive.streaming-inference/v1"
ALLOWED_STREAM_SORTS = ("probability", "window_end", "window_start", "machine_id", "count")

try:  # pragma: no cover - exercised in the Spark image
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    _HAS_PYSPARK = True
except Exception:  # noqa: BLE001 - pure helpers must work without PySpark
    PipelineModel = None  # type: ignore[assignment]
    SparkSession = None  # type: ignore[assignment]
    F = None  # type: ignore[assignment]
    DoubleType = StringType = StructField = StructType = None  # type: ignore[assignment]
    _HAS_PYSPARK = False


def _require_spark() -> None:
    if not _HAS_PYSPARK:
        raise RuntimeError("PySpark est requis pour l'inférence streaming")


def _to_float(value: Any, default: float = 0.0) -> float:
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
    try:
        return row[key]
    except Exception:  # noqa: BLE001
        return getattr(row, key, default)


def _as_mapping(row: Any) -> dict[str, Any]:
    if isinstance(row, Mapping):
        return dict(row)
    as_dict = getattr(row, "asDict", None)
    if callable(as_dict):
        try:
            return as_dict(recursive=True)
        except TypeError:
            return as_dict()
    return {}


def _epoch_ms(value: Any) -> int:
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value or "").strip()
    if not text:
        return 0
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            dt = datetime.strptime(text[:19], fmt).replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
        except ValueError:
            continue
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    except ValueError:
        return 0


# ---------------------------------------------------------------------------
# Manifest / deployment contract
# ---------------------------------------------------------------------------

def load_manifest(source: Any) -> dict[str, Any] | None:
    if isinstance(source, Mapping):
        return dict(source)
    if source is None:
        return None
    path = Path(source)
    if not path.exists():
        return None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return raw if isinstance(raw, dict) else None


def validate_manifest(source: Any) -> dict[str, Any]:
    """Validate a model manifest against the shared feature/deployment contract."""
    manifest = load_manifest(source)
    base = ml_features.validate_model_contract(manifest)
    checks = list(base.get("checks", []))
    if manifest:
        deployment = manifest.get("deployment") if isinstance(manifest.get("deployment"), dict) else {}
        threshold = _to_float(deployment.get("default_threshold"), -1.0)
        checks.append(
            {
                "name": "deployment.default_threshold",
                "ok": 0.0 <= threshold <= 1.0 and "default_threshold" in deployment,
                "detail": f"default_threshold={deployment.get('default_threshold')}",
            }
        )
        risk = deployment.get("risk_levels") if isinstance(deployment.get("risk_levels"), dict) else {}
        risk_ok = (
            set(risk) >= set(RISK_LEVELS)
            and all(0.0 <= _to_float(risk.get(level), -1.0) <= 1.0 for level in RISK_LEVELS)
            and _to_float(risk.get("élevé")) >= _to_float(risk.get("moyen")) >= _to_float(risk.get("faible"))
        )
        checks.append(
            {
                "name": "deployment.risk_levels",
                "ok": risk_ok,
                "detail": f"risk_levels={risk}",
            }
        )
        checks.append(
            {
                "name": "deployment.feature_window",
                "ok": str(deployment.get("feature_window", "")) == FEATURE_WINDOW
                and str(deployment.get("feature_slide", "")) == FEATURE_SLIDE,
                "detail": f"window={deployment.get('feature_window')} slide={deployment.get('feature_slide')}",
            }
        )
        checks.append(
            {
                "name": "deployment.label_horizon",
                "ok": _to_int(deployment.get("label_horizon_minutes"), 0)
                == ml_features.LABEL_HORIZON_MINUTES,
                "detail": f"label_horizon_minutes={deployment.get('label_horizon_minutes')}",
            }
        )
    failed = [c for c in checks if not c["ok"]]
    return {
        "schema": INFERENCE_SCHEMA,
        "valid": bool(checks) and not failed and bool(manifest),
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "checks": checks,
        "failed": failed,
        "issues": [f"{c['name']}: {c.get('detail', '')}".strip() for c in failed],
        "feature_contract": base.get("contract", {}),
    }


def manifest_default_threshold(source: Any, default: float = DEFAULT_THRESHOLD) -> float:
    manifest = load_manifest(source)
    if not manifest:
        return float(default)
    deployment = manifest.get("deployment") if isinstance(manifest.get("deployment"), dict) else {}
    threshold = _to_float(deployment.get("default_threshold"), float(default))
    return threshold if 0.0 <= threshold <= 1.0 else float(default)


# ---------------------------------------------------------------------------
# Pure inference helpers
# ---------------------------------------------------------------------------

def risk_level(probability: float) -> str:
    prob = _to_float(probability)
    if prob >= RISK_THRESHOLDS["élevé"]:
        return "élevé"
    if prob >= RISK_THRESHOLDS["moyen"]:
        return "moyen"
    return "faible"


def extract_probability(value: Any) -> float:
    """Extract positive-class probability from a Spark Vector, dict, list or scalar."""
    if value is None:
        return 0.0
    if isinstance(value, Mapping):
        for key in (1, "1", 1.0, "probability", "positive"):
            if key in value:
                return _to_float(value[key])
        return 0.0
    if isinstance(value, bool):
        return float(value)
    if isinstance(value, (int, float)):
        return _to_float(value)
    if isinstance(value, (list, tuple)):
        if len(value) >= 2:
            return _to_float(value[1])
        return _to_float(value[0]) if value else 0.0
    to_array = getattr(value, "toArray", None)
    if callable(to_array):
        try:
            arr = to_array()
            if len(arr) >= 2:
                return _to_float(arr[1])
            return _to_float(arr[0]) if len(arr) else 0.0
        except Exception:  # noqa: BLE001
            pass
    try:
        return _to_float(value[1])
    except Exception:  # noqa: BLE001
        try:
            return _to_float(value[0])
        except Exception:  # noqa: BLE001
            return 0.0


def feature_input_mapping(row: Any) -> dict[str, float]:
    return ml_features.feature_mapping(row, FEATURE_COLS)


def assemble_feature_vector(row: Any) -> list[float]:
    """Assemble features in the exact order used by Spark VectorAssembler."""
    return ml_features.feature_vector(row, FEATURE_COLS)


feature_vector = assemble_feature_vector


def assemble_prediction_record(
    row: Any,
    *,
    threshold: float = DEFAULT_THRESHOLD,
    source: str = "spark-mllib-streaming",
    row_key_fn: Any = None,
) -> dict[str, Any]:
    """Build one normalized prediction record (+ stable HBase key)."""
    mapping = _as_mapping(row) or {}
    raw_end = _get(row, "window_end", mapping.get("window_end", ""))
    raw_start = _get(row, "window_start", mapping.get("window_start", ""))
    machine_id = str(_get(row, "machine_id", mapping.get("machine_id", "")))
    end_iso = iso_from_value(raw_end)
    start_iso = iso_from_value(raw_start)
    end_ms = _epoch_ms(raw_end)
    raw_prob = _get(row, "probability", mapping.get("probability", 0.0))
    probability = round(extract_probability(raw_prob), 4)
    threshold = _to_float(threshold, DEFAULT_THRESHOLD)
    prediction = 1 if probability >= threshold else 0
    key_builder = row_key_fn or hbase_row_key
    return {
        "key": key_builder(machine_id, end_ms),
        "machine_id": machine_id,
        "window_start": start_iso,
        "window_end": end_iso,
        "probability": probability,
        "prediction": prediction,
        "risk_level": risk_level(probability),
        "count": _to_int(_get(row, "count", mapping.get("count", 0))),
        "source": str(source),
    }


def build_prediction_records(
    rows: Iterable[Any],
    *,
    threshold: float = DEFAULT_THRESHOLD,
    source: str = "spark-mllib-streaming",
) -> list[dict[str, Any]]:
    return [
        assemble_prediction_record(row, threshold=threshold, source=source)
        for row in rows
    ]


def hbase_fields_from_record(record: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "machine_id": record.get("machine_id", ""),
        "window_start": record.get("window_start", ""),
        "window_end": record.get("window_end", ""),
        "probability": record.get("probability", 0.0),
        "prediction": int(record.get("prediction", 0) or 0),
        "risk_level": record.get("risk_level", "faible"),
    }


def hbase_rows_from_records(records: Iterable[Mapping[str, Any]]) -> list[tuple[str, dict[str, Any]]]:
    return [
        (str(record.get("key", "")), hbase_fields_from_record(record))
        for record in records
    ]


# ---------------------------------------------------------------------------
# API filtering / sorting / summaries
# ---------------------------------------------------------------------------

def filter_predictions(
    rows: list[dict[str, Any]],
    *,
    machine_id: str = "",
    risk_level: str = "",
    prediction: int | None = None,
    min_probability: float = 0.0,
    max_probability: float = 1.0,
    window_from: str = "",
    window_to: str = "",
) -> list[dict[str, Any]]:
    filtered = rows
    if machine_id:
        needle = machine_id.strip().lower()
        filtered = [r for r in filtered if str(r.get("machine_id", "")).lower() == needle]
    if risk_level:
        filtered = [r for r in filtered if r.get("risk_level") == risk_level]
    if prediction is not None:
        filtered = [r for r in filtered if _to_int(r.get("prediction")) == int(prediction)]
    if min_probability > 0:
        filtered = [r for r in filtered if _to_float(r.get("probability")) >= float(min_probability)]
    if max_probability < 1.0:
        filtered = [r for r in filtered if _to_float(r.get("probability")) <= float(max_probability)]
    if window_from:
        filtered = [r for r in filtered if str(r.get("window_end", "")) >= window_from]
    if window_to:
        filtered = [r for r in filtered if str(r.get("window_end", "")) <= window_to]
    return filtered


def sort_predictions(rows: list[dict[str, Any]], sort: str = "probability", order: str = "desc") -> list[dict[str, Any]]:
    if sort not in ALLOWED_STREAM_SORTS:
        raise ValueError(f"sort invalide: {sort}")
    if order not in ("asc", "desc"):
        raise ValueError(f"order invalide: {order}")
    if sort in ("probability", "count"):
        key = lambda r: (  # noqa: E731
            _to_float(r.get(sort)),
            str(r.get("window_end", "")),
            str(r.get("machine_id", "")),
        )
    else:
        key = lambda r: (  # noqa: E731
            str(r.get(sort, "")),
            str(r.get("window_end", "")),
            str(r.get("machine_id", "")),
        )
    return sorted(rows, key=key, reverse=(order == "desc"))


def summarize_predictions(rows: list[dict[str, Any]]) -> dict[str, Any]:
    by_risk = {level: 0 for level in RISK_LEVELS}
    machines: set[str] = set()
    high_risk_machines: set[str] = set()
    predicted_positives = 0
    max_probability = 0.0
    top: dict[str, Any] | None = None
    for row in rows:
        prob = _to_float(row.get("probability"))
        level = str(row.get("risk_level") or risk_level(prob))
        if level in by_risk:
            by_risk[level] += 1
        mid = str(row.get("machine_id", ""))
        if mid:
            machines.add(mid)
            if level == "élevé":
                high_risk_machines.add(mid)
        if _to_int(row.get("prediction")) == 1:
            predicted_positives += 1
        if prob > max_probability:
            max_probability = prob
        if top is None or (prob, str(row.get("window_end", ""))) > (
            _to_float(top.get("probability")),
            str(top.get("window_end", "")),
        ):
            top = row
    return {
        "total": len(rows),
        "machines": len(machines),
        "high_risk": by_risk["élevé"],
        "medium_risk": by_risk["moyen"],
        "low_risk": by_risk["faible"],
        "high_risk_machines": sorted(high_risk_machines),
        "predicted_positives": predicted_positives,
        "max_probability": round(max_probability, 4),
        "top_prediction": (
            {
                "machine_id": str(top.get("machine_id", "")),
                "probability": round(_to_float(top.get("probability")), 4),
                "window_end": str(top.get("window_end", "")),
            }
            if top
            else None
        ),
    }


# ---------------------------------------------------------------------------
# Spark scoring (lazy imports)
# ---------------------------------------------------------------------------

def load_model(model_path: str | Path) -> Any:
    _require_spark()
    return PipelineModel.load(str(model_path))


def score_batch(
    model: Any,
    feature_df: Any,
    *,
    threshold: float = DEFAULT_THRESHOLD,
    source: str = "spark-mllib-streaming",
) -> list[dict[str, Any]]:
    """Apply the saved model to a streaming 30-minute feature batch."""
    _require_spark()
    model_input = feature_df.fillna(0.0, subset=FEATURE_COLS)
    preds = model.transform(model_input)
    prob_udf = F.udf(lambda v: extract_probability(v), DoubleType())
    selected = ["machine_id", "window_start", "window_end"]
    if "count" in preds.columns:
        selected.append("count")
    out_df = preds.select(
        *[F.col(name) for name in selected],
        prob_udf(F.col("probability")).alias("probability"),
    )
    rows = [r.asDict(recursive=True) for r in out_df.collect()]
    return build_prediction_records(rows, threshold=threshold, source=source)
