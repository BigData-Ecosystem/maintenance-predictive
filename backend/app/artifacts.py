"""Shared helpers for reading pipeline artifacts and demo data."""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

_ENV_DIR = os.environ.get("DATA_DIR")
if _ENV_DIR:
    DATA_DIR = Path(_ENV_DIR)
else:
    DATA_DIR = Path(__file__).resolve().parents[2] / "data"

ARTIFACTS_DIR = DATA_DIR / "artifacts"


def read_json(name: str, default: Any = None) -> Any:
    path = ARTIFACTS_DIR / name
    if not path.exists():
        return default
    try:
        with path.open(encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, json.JSONDecodeError):
        return default


def read_jsonl(name: str, limit: int | None = None) -> list[dict]:
    path = ARTIFACTS_DIR / name
    if not path.exists():
        return []
    rows: list[dict] = []
    try:
        with path.open(encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
                if limit is not None and len(rows) >= limit:
                    break
    except OSError:
        return []
    return rows


def read_csv_rows(name: str, limit: int | None = None) -> list[dict]:
    import csv

    path = ARTIFACTS_DIR / name
    if not path.exists():
        return []
    try:
        with path.open(encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            out = []
            for i, row in enumerate(reader):
                out.append(row)
                if limit is not None and i + 1 >= limit:
                    break
            return out
    except OSError:
        return []
