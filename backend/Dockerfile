FROM python:3.11-slim

WORKDIR /srv
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY backend/requirements.txt /srv/backend/requirements.txt
RUN pip install --no-cache-dir -r /srv/backend/requirements.txt

COPY backend /srv/backend
# Modules racine importés par les routers API (contrats, audit qualité,
# features ML, inférence streaming, contrat/plots entrepôt).
COPY tools /srv/tools
COPY generator /srv/generator
COPY streaming /srv/streaming
COPY warehouse /srv/warehouse
COPY ml /srv/ml
# Artefacts de démonstration (données de référence pour l'API) intégrés à
# l'image : l'API les lit dans /data/artifacts sans dépendre d'un montage.
COPY data/artifacts /data/artifacts
WORKDIR /srv/backend

EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
