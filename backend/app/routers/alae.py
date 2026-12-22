from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Query

from app.artifacts import read_csv_rows, read_json

router = APIRouter(prefix="/api", tags=["Traitement batch"])

NUMERIC_FIELDS = [
    "rows", "temp_min", "temp_max", "temp_mean",
    "vib_min", "vib_max", "vib_mean",
    "pressure_min", "pressure_max", "pressure_mean",
    "panne_count", "panne_rate",
]


def _clamp(value: float, low: float = 0.0, high: float = 1.0) -> float:
    return max(low, min(high, value))


def _load_daily() -> list[dict[str, Any]]:
    rows = read_json("daily_stats.json", None)
    if rows is None:
        rows = read_csv_rows("daily_stats.csv")
    out = []
    for row in rows or []:
        item = dict(row)
        item["machine_id"] = str(item.get("machine_id"))
        item["date"] = str(item.get("date"))
        for key in NUMERIC_FIELDS:
            try:
                item[key] = float(item.get(key, 0) or 0)
            except (TypeError, ValueError):
                item[key] = 0.0
        item["panne_count"] = int(item["panne_count"])
        item["rows"] = int(item["rows"])
        out.append(item)
    return out


def _machine_summary(machine_id: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
    total_rows = sum(r["rows"] for r in rows) or 1
    panne_count = int(sum(r["panne_count"] for r in rows))
    temp_mean = sum(r["temp_mean"] * r["rows"] for r in rows) / total_rows
    vib_mean = sum(r["vib_mean"] * r["rows"] for r in rows) / total_rows
    pressure_mean = sum(r["pressure_mean"] * r["rows"] for r in rows) / total_rows
    temp_max = max(r["temp_max"] for r in rows)
    vib_max = max(r["vib_max"] for r in rows)
    pressure_min = min(r["pressure_min"] for r in rows)
    temp_min = min(r["temp_min"] for r in rows)
    pressure_max = max(r["pressure_max"] for r in rows)
    vib_min = min(r["vib_min"] for r in rows)

    panne_ratio = panne_count / total_rows
    risk = (
        50.0 * _clamp(panne_ratio / 0.02)
        + 20.0 * _clamp((temp_max - 85.0) / 15.0)
        + 20.0 * _clamp((vib_max - 7.0) / 3.0)
        + 10.0 * _clamp((3.2 - pressure_min) / 1.2)
    )
    risk = round(min(100.0, risk), 1)
    if risk >= 65:
        status = "critique"
    elif risk >= 30:
        status = "surveillance"
    else:
        status = "normal"

    latest = sorted(rows, key=lambda r: r["date"])[-1]
    return {
        "machine_id": machine_id,
        "status": status,
        "risk_score": risk,
        "days": len(rows),
        "rows_total": total_rows,
        "panne_count": panne_count,
        "panne_rate": round(panne_ratio, 5),
        "temp_mean": round(temp_mean, 2),
        "temp_min": round(temp_min, 2),
        "temp_max": round(temp_max, 2),
        "vib_mean": round(vib_mean, 3),
        "vib_min": round(vib_min, 3),
        "vib_max": round(vib_max, 3),
        "pressure_mean": round(pressure_mean, 3),
        "pressure_min": round(pressure_min, 3),
        "pressure_max": round(pressure_max, 3),
        "last_date": latest["date"],
        "last_temp_mean": latest["temp_mean"],
        "last_vib_mean": latest["vib_mean"],
        "last_pressure_mean": latest["pressure_mean"],
    }


def _all_machines() -> list[dict[str, Any]]:
    daily = _load_daily()
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in daily:
        grouped.setdefault(row["machine_id"], []).append(row)
    return [_machine_summary(mid, rows) for mid, rows in sorted(grouped.items())]


@router.get("/machines")
def list_machines(
    search: str = Query("", description="filtre sur machine_id"),
    status: str = Query("", description="normal | surveillance | critique"),
    sort: str = Query("risk", description="risk | panne | temp | vib | machine"),
    limit: int = Query(500, ge=1, le=2000),
):
    machines = _all_machines()
    if search:
        q = search.strip().lower()
        machines = [m for m in machines if q in m["machine_id"].lower()]
    if status:
        machines = [m for m in machines if m["status"] == status]
    if sort == "panne":
        machines.sort(key=lambda m: (-m["panne_count"], -m["risk_score"]))
    elif sort == "temp":
        machines.sort(key=lambda m: (-m["temp_max"], -m["risk_score"]))
    elif sort == "vib":
        machines.sort(key=lambda m: (-m["vib_max"], -m["risk_score"]))
    elif sort == "machine":
        machines.sort(key=lambda m: m["machine_id"])
    else:
        machines.sort(key=lambda m: (-m["risk_score"], -m["panne_count"]))

    return {
        "total": len(machines),
        "machines": machines[:limit],
        "summary": {
            "machines": len({m["machine_id"] for m in _all_machines()}),
            "panne_rows": int(sum(m["panne_count"] for m in machines)),
            "max_temp": max((m["temp_max"] for m in machines), default=None),
            "max_vibration": max((m["vib_max"] for m in machines), default=None),
            "critical": sum(1 for m in machines if m["status"] == "critique"),
        },
    }


@router.get("/machines/{machine_id}")
def get_machine(machine_id: str):
    daily = [r for r in _load_daily() if r["machine_id"] == machine_id]
    if not daily:
        raise HTTPException(status_code=404, detail=f"Machine {machine_id} introuvable")
    daily_sorted = sorted(daily, key=lambda r: r["date"])
    return {
        "machine": _machine_summary(machine_id, daily_sorted),
        "daily": daily_sorted,
    }


@router.get("/batch/summary")
def batch_summary():
    return read_json("batch_summary.json", {})


@router.get("/batch/daily")
def batch_daily(limit: int = Query(5000, ge=1, le=20000)):
    return {"rows": _load_daily()[:limit]}
