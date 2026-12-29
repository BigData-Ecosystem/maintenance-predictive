FROM python:3.11-slim

WORKDIR /srv
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY backend/requirements.txt /srv/backend/requirements.txt
RUN pip install --no-cache-dir -r /srv/backend/requirements.txt

# Client Docker + plugin compose : permet à la console web de déclencher le
# pipeline (Pig, MapReduce, Spark MLlib, streaming) sur l'hôte via le socket
# Docker monté par docker-compose (repo monté sur /project).
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL https://download.docker.com/linux/static/stable/x86_64/docker-27.3.1.tgz -o /tmp/docker.tgz \
    && tar -xzf /tmp/docker.tgz -C /tmp \
    && mv /tmp/docker/docker /usr/local/bin/docker \
    && mkdir -p /usr/local/lib/docker/cli-plugins \
    && curl -fsSL https://github.com/docker/compose/releases/download/v2.29.7/docker-compose-linux-x86_64 -o /usr/local/lib/docker/cli-plugins/docker-compose \
    && chmod +x /usr/local/bin/docker /usr/local/lib/docker/cli-plugins/docker-compose \
    && rm -rf /tmp/docker /tmp/docker.tgz \
    && docker --version && docker compose version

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
