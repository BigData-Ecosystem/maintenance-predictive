"""API Console pipeline — déclenchement des tâches par rôle depuis le web."""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import JSONResponse

from app.runner import runner
from app.tasks import TASKS_BY_ID

router = APIRouter(prefix="/api/pipeline", tags=["Console pipeline"])


@router.get("/tasks")
def pipeline_tasks():
    """Liste des tâches groupées par rôle + état courant."""
    return runner.snapshot()


@router.get("/status")
def pipeline_status():
    return runner.snapshot()


@router.post("/tasks/{task_id}/run")
def pipeline_run_task(task_id: str):
    if task_id not in TASKS_BY_ID:
        raise HTTPException(status_code=404, detail=f"tâche inconnue: {task_id}")
    if not runner.start_task(task_id):
        raise HTTPException(status_code=409, detail="une exécution est déjà en cours")
    return JSONResponse(status_code=202, content={"ok": True, "task_id": task_id, "status": "running"})


@router.post("/run-all")
def pipeline_run_all(mode: str = Query("sample", pattern="^(sample|full)$")):
    if not runner.start_pipeline(mode):
        raise HTTPException(status_code=409, detail="une exécution est déjà en cours")
    return JSONResponse(status_code=202, content={"ok": True, "mode": mode, "status": "running"})
