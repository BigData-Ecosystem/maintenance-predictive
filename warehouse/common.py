"""Pure-Python helpers for the warehouse package (no Spark dependency)."""
from __future__ import annotations

import re
from typing import Any

META_RE = re.compile(r"^--\s*@(\w+)\s+(.*)$")


def parse_sql_queries(sql_text: str) -> list[dict[str, str]]:
    """Parse a .sql file into named queries.

    Statements are separated by ``;``.  Leading metadata comment lines of the
    form ``-- @name value`` (name, title, description) are extracted from each
    statement; other SQL comment lines are preserved in the query text.
    """
    queries: list[dict[str, str]] = []
    for idx, block in enumerate(sql_text.split(";"), start=1):
        lines = [line.rstrip() for line in block.strip().splitlines()]
        if not lines:
            continue
        meta: dict[str, str] = {}
        sql_lines: list[str] = []
        for line in lines:
            match = META_RE.match(line.strip())
            if match:
                meta[match.group(1).lower()] = match.group(2).strip()
            else:
                sql_lines.append(line)
        sql = "\n".join(sql_lines).strip()
        # Ignore blocks that contain only SQL comments (e.g. trailing note after ';')
        if not sql or all(not line.strip() or line.strip().startswith("--") for line in sql_lines):
            continue
        name = meta.get("name") or f"query_{idx}"
        queries.append(
            {
                "name": name,
                "title": meta.get("title") or name.replace("_", " "),
                "description": meta.get("description", ""),
                "sql": sql,
            }
        )
    return queries


def json_safe_value(value: Any) -> Any:
    """Convert Spark Row values to JSON-serializable, rounded values."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return round(value, 4)
    if isinstance(value, dict):
        return {str(k): json_safe_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe_value(v) for v in value]
    if hasattr(value, "strftime"):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return str(value)


def format_bytes(size: int | float) -> str:
    size = float(size or 0)
    for unit in ("o", "Ko", "Mo", "Go"):
        if size < 1024 or unit == "Go":
            return f"{size:.1f} {unit}" if unit != "o" else f"{int(size)} o"
        size /= 1024
    return f"{size:.1f} Go"


def summarize_tables(tables: list[dict[str, Any]]) -> dict[str, Any]:
    """Small summary used by the API/frontend from warehouse summary tables."""
    out: dict[str, Any] = {"total_tables": len(tables), "total_size_bytes": 0}
    for table in tables:
        out["total_size_bytes"] += int(table.get("size_bytes") or 0)
    return out
