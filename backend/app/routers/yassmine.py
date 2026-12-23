"""API Entrepôt Hive/Parquet, requêtes analytiques et benchmarks."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import FileResponse

from app import artifacts
from app.artifacts import read_json

router = APIRouter(prefix="/api", tags=["Entrepôt & benchmarks"])

DEFAULT_PLOT_TITLES = {
    "daily_activity.png": "Activité quotidienne",
    "threshold_exceedance.png": "Dépassements de seuils par jour",
    "hourly_failure_profile.png": "Profil horaire des pannes",
    "benchmark_latency.png": "Latence du benchmark",
    "benchmark_storage.png": "Empreinte disque",
}


def _plots_dir() -> Path:
    return Path(artifacts.ARTIFACTS_DIR) / "plots"


def _list_plots() -> list[dict[str, str]]:
    plots_dir = _plots_dir()
    if not plots_dir.exists():
        return []
    meta = read_json("plots/plots_meta.json", {}) or {}
    titles = DEFAULT_PLOT_TITLES.copy()
    for item in meta.get("files", []) if isinstance(meta, dict) else []:
        if isinstance(item, dict) and item.get("name"):
            titles[item["name"]] = str(item.get("title") or item["name"])
    out: list[dict[str, str]] = []
    for path in sorted(plots_dir.glob("*.png")):
        out.append(
            {
                "name": path.name,
                "title": titles.get(path.name, path.stem.replace("_", " ")),
                "url": f"/api/warehouse/plots/{path.name}",
                "size_bytes": str(path.stat().st_size),
            }
        )
    return out


@router.get("/warehouse/summary")
@router.get("/warehouse")
def warehouse_summary() -> dict[str, Any]:
    raw = read_json("warehouse_summary.json", None)
    if not isinstance(raw, dict):
        return {
            "available": False,
            "totals": {"measures": 0, "machines": 0, "days": 0, "failure_measures": 0, "partitions": 0},
            "tables": [],
            "partitions": [],
            "queries": [],
            "storage": {},
            "source": {},
        }
    payload = dict(raw)
    payload["available"] = True
    payload.setdefault("tables", [])
    payload.setdefault("partitions", [])
    payload.setdefault("queries", [])
    payload.setdefault("totals", {})
    payload.setdefault("storage", {})
    return payload


def _query_document() -> dict[str, Any] | None:
    raw = read_json("queries_results.json", None)
    if not isinstance(raw, dict) or not isinstance(raw.get("queries"), list):
        return None
    return raw


@router.get("/warehouse/queries")
def warehouse_queries(
    name: str = Query("", description="nom exact de requête (optionnel)"),
    search: str = Query("", description="recherche dans nom/titre/description/SQL"),
    limit: int | None = Query(None, ge=0, le=500, description="nombre max de requêtes retournées"),
) -> dict[str, Any]:
    raw = _query_document()
    if raw is None:
        return {
            "available": False,
            "generated_at": "",
            "source_rows": 0,
            "total": 0,
            "returned": 0,
            "names": [],
            "all_names": [],
            "queries": [],
        }
    all_queries = [q for q in raw["queries"] if isinstance(q, dict)]
    all_names = [str(q.get("name", "")) for q in all_queries]
    queries = all_queries
    if name:
        queries = [q for q in queries if q.get("name") == name]
    if search:
        needle = search.strip().lower()

        def matches(q: dict[str, Any]) -> bool:
            haystack = " ".join(
                str(q.get(k, "")) for k in ("name", "title", "description", "sql")
            ).lower()
            return needle in haystack

        queries = [q for q in queries if matches(q)]
    total = len(queries)
    if limit is not None:
        queries = queries[:limit]
    return {
        "available": True,
        "generated_at": raw.get("generated_at", ""),
        "source_rows": raw.get("source_rows", 0),
        "total": total,
        "returned": len(queries),
        "names": [q.get("name", "") for q in queries],
        "all_names": all_names,
        "queries": queries,
    }


@router.get("/warehouse/queries/{name}")
def warehouse_query(name: str) -> dict[str, Any]:
    raw = _query_document()
    if raw is None:
        raise HTTPException(status_code=404, detail="Résultats de requêtes indisponibles")
    for q in raw["queries"]:
        if isinstance(q, dict) and q.get("name") == name:
            return {
                "available": True,
                "generated_at": raw.get("generated_at", ""),
                "source_rows": raw.get("source_rows", 0),
                "query": q,
            }
    raise HTTPException(status_code=404, detail=f"Requête {name} introuvable")


@router.get("/warehouse/benchmark")
def warehouse_benchmark() -> dict[str, Any]:
    raw = read_json("benchmark.json", None)
    if not isinstance(raw, dict):
        return {"available": False, "formats": [], "dataset": {}, "checksums": {}}
    payload = dict(raw)
    payload["available"] = True
    payload.setdefault("formats", [])
    payload.setdefault("dataset", {})
    payload.setdefault("checksums", {})
    return payload


@router.get("/warehouse/plots")
def warehouse_plots() -> dict[str, Any]:
    plots = _list_plots()
    return {"available": bool(plots), "total": len(plots), "plots": plots}


@router.get("/warehouse/plots/{filename}")
def warehouse_plot_file(filename: str) -> FileResponse:
    # Strict validation: only plain .png filenames inside the plots directory.
    if not filename.endswith(".png") or "/" in filename or "\\" in filename or ".." in filename:
        raise HTTPException(status_code=404, detail="Graphique introuvable")
    path = _plots_dir() / filename
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Graphique introuvable")
    return FileResponse(path, media_type="image/png", filename=filename)
