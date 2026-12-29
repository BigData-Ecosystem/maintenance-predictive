from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.artifacts import ARTIFACTS_DIR, DATA_DIR
from app.routers import alae, insaf, motee, naoufal, pipeline, yassmine

app = FastAPI(
    title="Maintenance Prédictive API",
    description="API de restitution pour la plateforme de maintenance prédictive Big Data",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
def health():
    return {
        "status": "ok",
        "service": "maintenance-predictive-api",
        "data_dir": str(DATA_DIR),
        "artifacts_found": ARTIFACTS_DIR.exists(),
    }


for module in (insaf, alae, motee, naoufal, yassmine, pipeline):
    app.include_router(module.router)
