SHELL := /bin/bash
COMPOSE := docker compose

.PHONY: help up down logs build backend frontend seed sample full stream pig mapreduce warehouse ml bench test clean status push-branches

help:
	@echo "Maintenance Prédictive — commandes utiles"
	@echo "  make up          : démarre HDFS, Spark, Hive, HBase, backend et frontend"
	@echo "  make sample      : génère un petit jeu de données de démonstration"
	@echo "  make full        : génère le jeu complet (200 machines, 10 s, 7 jours, ~12M lignes)"
	@echo "  make load-hdfs   : charge data/raw dans HDFS /projet/raw"
	@echo "  make pig         : lance le nettoyage Pig vers /projet/clean"
	@echo "  make mapreduce   : lance les statistiques Hadoop Streaming vers /projet/stats"
	@echo "  make warehouse   : construit les tables Parquet partitionnées"
	@echo "  make ml          : entraîne et évalue le Random Forest MLlib"
	@echo "  make bench       : compare CSV / Parquet / Parquet partitionné"
	@echo "  make stream      : lance le flux temps réel de démonstration"
	@echo "  make test        : lance les tests Python"

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

build:
	$(COMPOSE) build

backend:
	cd backend && uvicorn app.main:app --host 0.0.0.0 --port $(BACKEND_PORT)

frontend:
	cd frontend && npm install && npm run dev

sample:
	python3 generator/generate.py --machines 12 --days 2 --interval 60 --output data/sample/raw --mode sample

full:
	python3 generator/generate.py --machines 200 --days 7 --interval 10 --output data/raw --mode full

test:
	python3 -m pytest -q

clean:
	rm -rf data/raw data/stream data/clean data/stats data/warehouse data/checkpoints data/runtime models spark-warehouse metastore_db derby.log
