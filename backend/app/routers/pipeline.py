"""API Console pipeline — import de données et déclenchement des tâches par rôle."""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from app import uploads
from app.runner import runner
from app.tasks import TASKS_BY_ID

router = APIRouter(prefix="/api/pipeline", tags=["Console pipeline"])


def _ensure_idle() -> None:
    if runner.busy():
        raise HTTPException(
            status_code=409,
            detail="une exécution est en cours — attendez la fin avant d'importer des données",
        )


@router.get("/tasks")
def pipeline_tasks():
    """Liste des tâches groupées par rôle + état courant."""
    return runner.snapshot()


@router.get("/status")
def pipeline_status():
    return runner.snapshot()


@router.get("/dataset")
def pipeline_dataset():
    """Jeu de données courant dans data/raw + résumé (source, fichiers, volumes)."""
    return uploads.dataset_info()


@router.post("/uploads/init")
def pipeline_upload_init():
    """Ouvre une session d'import multi-fichiers."""
    _ensure_idle()
    return uploads.init_upload()


@router.post("/uploads/{upload_id}/files")
async def pipeline_upload_file(
    upload_id: str,
    request: Request,
    filename: str = Query(..., min_length=1),
):
    """Reçoit un CSV brut (corps de la requête) dans la session d'import."""
    _ensure_idle()
    try:
        return await uploads.write_upload_stream_async(
            upload_id, filename, request.stream()
        )
    except uploads.UploadError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/uploads/{upload_id}/finalize")
def pipeline_upload_finalize(upload_id: str):
    """Valide les CSV, remplace data/raw (découpage par jour) et le résumé."""
    _ensure_idle()
    try:
        return uploads.finalize_upload(upload_id)
    except uploads.UploadError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/uploads")
async def pipeline_upload_single(request: Request, filename: str = Query(..., min_length=1)):
    """Import en un appel d'un seul CSV (curl / tests)."""
    _ensure_idle()
    try:
        session = uploads.init_upload()
        await uploads.write_upload_stream_async(
            session["upload_id"], filename, request.stream()
        )
        return uploads.finalize_upload(session["upload_id"])
    except uploads.UploadError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/tasks/{task_id}/run")
def pipeline_run_task(task_id: str):
    if task_id not in TASKS_BY_ID:
        raise HTTPException(status_code=404, detail=f"tâche inconnue: {task_id}")
    if not runner.start_task(task_id):
        raise HTTPException(status_code=409, detail="une exécution est déjà en cours")
    return JSONResponse(status_code=202, content={"ok": True, "task_id": task_id, "status": "running"})


@router.post("/run-all")
def pipeline_run_all(mode: str = Query("sample", pattern="^(sample|full|upload)$")):
    if not runner.start_pipeline(mode):
        raise HTTPException(status_code=409, detail="une exécution est déjà en cours")
    return JSONResponse(status_code=202, content={"ok": True, "mode": mode, "status": "running"})
