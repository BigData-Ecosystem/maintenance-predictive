"""Yassmine — contrat pur Python du résumé d'entrepôt (V3).

Ce module ne dépend ni de Spark ni de FastAPI. Il normalise
``warehouse_summary.json`` et vérifie la cohérence du contrat exposé par
``/api/warehouse/summary`` : totaux, partitions, tables, stockage et
résultats de requêtes. Les artefacts absents restent un état valide
(``available: false``) sans lever d'exception.
"""
from __future__ import annotations

import re
import time
from typing import Any

SUMMARY_SCHEMA = "maintenance-predictive.warehouse-summary/v1"

PARTITION_KEY = "dt"
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

REQUIRED_TABLES = ("clean_parquet", "machine_daily")

TABLE_COLUMNS: dict[str, list[str]] = {
    "clean_parquet": [
        "machine_id",
        "event_time",
        "temperature",
        "vibration",
        "pression",
        "panne",
        "dt",
    ],
    "machine_daily": [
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
}

TOTAL_FIELDS = ("measures", "machines", "days", "failure_measures", "partitions")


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


def _normalize_partitions(raw_partitions: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    if not isinstance(raw_partitions, list):
        return out
    for item in raw_partitions:
        if not isinstance(item, dict):
            continue
        dt = str(item.get("dt", ""))
        out.append({"dt": dt, "measures": max(0, _to_int(item.get("measures")))})
    out.sort(key=lambda p: p["dt"])
    return out


def _normalize_table(table: dict[str, Any]) -> dict[str, Any]:
    out = dict(table)
    name = str(out.get("name", ""))
    out["name"] = name
    out["rows"] = max(0, _to_int(out.get("rows")))
    out["size_bytes"] = max(0, _to_int(out.get("size_bytes")))
    out["format"] = str(out.get("format", "Parquet"))
    out["columns"] = [str(c).lower() for c in (out.get("columns") or []) if str(c).strip()]
    out["partitioned_by"] = out.get("partitioned_by")
    if name in TABLE_COLUMNS and not out["columns"]:
        out["columns"] = list(TABLE_COLUMNS[name])
    return out


def _normalize_storage(storage: Any) -> dict[str, Any]:
    raw = storage if isinstance(storage, dict) else {}
    out: dict[str, Any] = {}
    for key, value in raw.items():
        if isinstance(value, bool):
            out[str(key)] = value
        elif isinstance(value, (int, float)):
            out[str(key)] = value
        elif value is None:
            out[str(key)] = None
        elif isinstance(value, dict):
            out[str(key)] = dict(value)
        else:
            out[str(key)] = value
    for key in ("clean_csv_bytes", "clean_parquet_bytes", "machine_daily_bytes"):
        out[key] = max(0, _to_int(out.get(key)))
    out["compression_ratio_parquet_vs_csv"] = round(
        _to_float(out.get("compression_ratio_parquet_vs_csv")), 2
    )
    formatted: dict[str, str] = {}
    for key, value in out.items():
        if key.endswith("_bytes") and isinstance(value, (int, float)):
            size = float(value)
            for unit in ("o", "Ko", "Mo", "Go"):
                if size < 1024 or unit == "Go":
                    formatted[key] = f"{size:.1f} {unit}" if unit != "o" else f"{int(size)} o"
                    break
                size /= 1024
    if formatted:
        out["formatted"] = formatted
    return out


def _empty_totals() -> dict[str, int]:
    return {field: 0 for field in TOTAL_FIELDS}


def empty_summary() -> dict[str, Any]:
    """Réponse stable quand aucun artefact d'entrepôt n'est présent."""
    return {
        "available": False,
        "schema": SUMMARY_SCHEMA,
        "generated_at": "",
        "totals": _empty_totals(),
        "partitions": [],
        "tables": [],
        "storage": {},
        "queries": [],
        "source": {},
        "hive_database": "maintenance",
        "hive_ddl": "warehouse/hive_ddl.sql",
        "contract": {
            "summary_schema": SUMMARY_SCHEMA,
            "partition_key": PARTITION_KEY,
            "required_tables": list(REQUIRED_TABLES),
            "table_columns": {k: list(v) for k, v in TABLE_COLUMNS.items()},
        },
        "validation": {
            "valid": False,
            "checks_total": 0,
            "checks_passed": 0,
            "issues": ["warehouse_summary.json absent"],
            "checks": [],
        },
    }


def normalize_summary(raw: Any) -> dict[str, Any]:
    """Normalise un résumé brut (sans valider) et complète les totaux dérivables."""
    if not isinstance(raw, dict) or not raw:
        return empty_summary()

    out = dict(raw)
    partitions = _normalize_partitions(raw.get("partitions"))
    tables = [_normalize_table(t) for t in (raw.get("tables") or []) if isinstance(t, dict)]
    storage = _normalize_storage(raw.get("storage"))

    totals_raw = raw.get("totals") if isinstance(raw.get("totals"), dict) else {}
    totals: dict[str, int] = {
        "measures": max(0, _to_int(totals_raw.get("measures"))),
        "machines": max(0, _to_int(totals_raw.get("machines"))),
        "days": max(0, _to_int(totals_raw.get("days"))),
        "failure_measures": max(0, _to_int(totals_raw.get("failure_measures"))),
        "partitions": max(0, _to_int(totals_raw.get("partitions"))),
    }
    if partitions:
        partition_sum = sum(p["measures"] for p in partitions)
        if "measures" not in totals_raw:
            totals["measures"] = partition_sum
        if "days" not in totals_raw or totals["days"] == 0:
            totals["days"] = len(partitions)
        if "partitions" not in totals_raw or totals["partitions"] == 0:
            totals["partitions"] = len(partitions)
    if not tables:
        tables = []
    queries = [q for q in (raw.get("queries") or []) if isinstance(q, dict)]
    queries = [
        {
            **q,
            "name": str(q.get("name", "")),
            "title": str(q.get("title", "")),
            "rows": max(0, _to_int(q.get("rows"))),
            "elapsed_ms": round(_to_float(q.get("elapsed_ms")), 1),
        }
        for q in queries
    ]

    out.update(
        {
            "available": True,
            "schema": str(raw.get("schema") or SUMMARY_SCHEMA),
            "generated_at": str(raw.get("generated_at", "")),
            "totals": totals,
            "partitions": partitions,
            "tables": tables,
            "storage": storage,
            "queries": queries,
            "source": dict(raw.get("source") or {}) if isinstance(raw.get("source"), dict) else {},
            "hive_database": str(raw.get("hive_database") or "maintenance"),
            "hive_ddl": str(raw.get("hive_ddl") or "warehouse/hive_ddl.sql"),
            "contract": {
                "summary_schema": SUMMARY_SCHEMA,
                "partition_key": PARTITION_KEY,
                "required_tables": list(REQUIRED_TABLES),
                "table_columns": {k: list(v) for k, v in TABLE_COLUMNS.items()},
            },
        }
    )
    if "build_seconds" in raw:
        out["build_seconds"] = _to_float(raw.get("build_seconds"))
    return out


def validate_summary_contract(normalized: dict[str, Any], queries_doc: Any = None) -> dict[str, Any]:
    """Contrôle le contrat logique du résumé normalisé + résultats de requêtes.

    Retourne ``valid``, ``checks`` (name/ok/detail), ``issues`` (détails des
    échecs), ``checks_total`` et ``checks_passed``. Aucun accès disque.
    """
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    if not isinstance(normalized, dict) or not normalized.get("available"):
        check("summary.present", False, "warehouse_summary.json absent")
        return _report(checks)

    totals = normalized.get("totals") if isinstance(normalized.get("totals"), dict) else {}
    measures = _to_int(totals.get("measures"))
    machines = _to_int(totals.get("machines"))
    days = _to_int(totals.get("days"))
    partitions = normalized.get("partitions") if isinstance(normalized.get("partitions"), list) else []

    check("totals.measures_positive", measures > 0, f"measures={measures}")
    check("totals.machines_positive", machines > 0, f"machines={machines}")
    check("totals.days_positive", days > 0, f"days={days}")
    check(
        "totals.partitions_match_days",
        _to_int(totals.get("partitions")) == len(partitions) == days,
        f"partitions={totals.get('partitions')} len={len(partitions)} days={days}",
    )
    partition_sum = sum(_to_int(p.get("measures")) for p in partitions if isinstance(p, dict))
    check(
        "partitions.sum_equals_measures",
        bool(partitions) and partition_sum == measures,
        f"sum={partition_sum} measures={measures}",
    )
    dates = [str(p.get("dt", "")) for p in partitions if isinstance(p, dict)]
    check(
        "partitions.unique_iso_dates",
        bool(dates) and len(set(dates)) == len(dates) and all(DATE_RE.match(d) for d in dates),
        f"dates={dates[:5]}{'…' if len(dates) > 5 else ''}",
    )
    failures = _to_int(totals.get("failure_measures"))
    check("totals.failures_bounded", 0 <= failures <= measures, f"failures={failures} measures={measures}")

    tables = {str(t.get("name")): t for t in (normalized.get("tables") or []) if isinstance(t, dict)}
    check(
        "tables.required_present",
        all(name in tables for name in REQUIRED_TABLES),
        f"tables={sorted(tables)}",
    )
    clean = tables.get("clean_parquet", {})
    daily = tables.get("machine_daily", {})
    if clean:
        check(
            "clean_parquet.rows_equal_measures",
            _to_int(clean.get("rows")) == measures,
            f"rows={clean.get('rows')} measures={measures}",
        )
        check(
            "clean_parquet.partitioned_by_dt",
            clean.get("partitioned_by") == PARTITION_KEY,
            f"partitioned_by={clean.get('partitioned_by')!r}",
        )
        cols = [str(c).lower() for c in clean.get("columns") or []]
        check(
            "clean_parquet.columns_contract",
            cols == TABLE_COLUMNS["clean_parquet"],
            f"columns={cols}",
        )
    if daily:
        daily_rows = _to_int(daily.get("rows"))
        check("machine_daily.rows_positive", daily_rows > 0, f"rows={daily_rows}")
        check(
            "machine_daily.rows_bounded",
            daily_rows <= max(machines, 0) * max(days, 1),
            f"rows={daily_rows} max={machines * max(days, 1)}",
        )
        cols = [str(c).lower() for c in daily.get("columns") or []]
        check(
            "machine_daily.columns_contract",
            cols == TABLE_COLUMNS["machine_daily"],
            f"columns={cols}",
        )

    storage = normalized.get("storage") if isinstance(normalized.get("storage"), dict) else {}
    check(
        "storage.bytes_positive",
        _to_int(storage.get("clean_parquet_bytes")) > 0
        and _to_int(storage.get("machine_daily_bytes")) > 0,
        f"clean={storage.get('clean_parquet_bytes')} daily={storage.get('machine_daily_bytes')}",
    )
    check(
        "storage.compression_ratio_positive",
        _to_float(storage.get("compression_ratio_parquet_vs_csv")) > 0,
        f"ratio={storage.get('compression_ratio_parquet_vs_csv')}",
    )

    summary_queries = normalized.get("queries") if isinstance(normalized.get("queries"), list) else []
    if isinstance(queries_doc, dict) and isinstance(queries_doc.get("queries"), list):
        queries = [q for q in queries_doc["queries"] if isinstance(q, dict)]
        check("queries.present", len(queries) > 0, f"queries={len(queries)}")
        check(
            "queries.source_rows_equal_measures",
            _to_int(queries_doc.get("source_rows")) == measures,
            f"source_rows={queries_doc.get('source_rows')} measures={measures}",
        )
        check(
            "queries.names_match_summary",
            [str(q.get("name", "")) for q in summary_queries]
            == [str(q.get("name", "")) for q in queries],
            f"summary={[q.get('name') for q in summary_queries]} results={[q.get('name') for q in queries]}",
        )
        shape_ok = True
        detail = "ok"
        for q in queries:
            columns = q.get("columns") if isinstance(q.get("columns"), list) else []
            rows = q.get("rows") if isinstance(q.get("rows"), list) else []
            if _to_int(q.get("row_count"), -1) != len(rows):
                shape_ok, detail = False, f"{q.get('name')}: row_count != len(rows)"
                break
            if any(not isinstance(r, list) or len(r) != len(columns) for r in rows):
                shape_ok, detail = False, f"{q.get('name')}: width mismatch"
                break
            if not str(q.get("sql", "")).strip():
                shape_ok, detail = False, f"{q.get('name')}: sql vide"
                break
        check("queries.result_shapes", shape_ok, detail)
    else:
        check("queries.present", bool(summary_queries), "queries_results.json absent")

    return _report(checks)


def _report(checks: list[dict[str, Any]]) -> dict[str, Any]:
    failed = [c for c in checks if not c["ok"]]
    return {
        "valid": bool(checks) and not failed,
        "checks_total": len(checks),
        "checks_passed": len(checks) - len(failed),
        "issues": [f"{c['name']}: {c['detail']}" for c in failed],
        "checks": checks,
    }


def summary_contract_view(raw: Any, queries_doc: Any = None) -> dict[str, Any]:
    """Vue API complète : résumé normalisé + validation du contrat."""
    normalized = normalize_summary(raw)
    normalized["validation"] = validate_summary_contract(normalized, queries_doc)
    normalized["table_count"] = len(normalized.get("tables") or [])
    normalized["partition_count"] = len(normalized.get("partitions") or [])
    normalized["query_count"] = len(normalized.get("queries") or [])
    return normalized


def contract_document() -> dict[str, Any]:
    """Description statique du contrat (endpoint /api/warehouse/contract)."""
    return {
        "schema": SUMMARY_SCHEMA,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "partition_key": PARTITION_KEY,
        "required_tables": list(REQUIRED_TABLES),
        "table_columns": {k: list(v) for k, v in TABLE_COLUMNS.items()},
        "total_fields": list(TOTAL_FIELDS),
        "artifact": "warehouse_summary.json",
        "queries_artifact": "queries_results.json",
        "hive_ddl": "warehouse/hive_ddl.sql",
    }
