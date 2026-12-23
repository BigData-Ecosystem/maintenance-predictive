SHELL := /bin/bash
COMPOSE := docker compose

.PHONY: help up down logs build backend frontend sample full load-hdfs pig mapreduce warehouse ml score-batch bench stream stream-all test clean quality-audit

help:
	@echo "Maintenance Prédictive — commandes utiles"
	@echo "  make up          : démarre HDFS, Spark, Hive, HBase, backend et frontend"
	@echo "  make down        : arrête la plateforme Docker"
	@echo "  make sample      : génère un petit jeu de données de démonstration (12 machines, 2 jours, 60 s)"
	@echo "  make full        : génère le jeu complet (200 machines, 10 s, 7 jours, ~12,1M lignes)"
	@echo "  make load-hdfs   : charge data/raw dans HDFS /projet/raw"
	@echo "  make pig         : lance le nettoyage Pig vers /projet/clean et data/clean"
	@echo "  make mapreduce   : lance les statistiques Hadoop Streaming vers /projet/stats"
	@echo "  make warehouse   : construit les tables Parquet partitionnées et exécute les requêtes SQL"
	@echo "  make quality-audit : audite la qualité des données générées (résumé + CSV bruts)"
	@echo "  make ml          : entraîne et évalue le Random Forest MLlib"
	@echo "  make score-batch : score batch hors-ligne avec le modèle sauvegardé"
	@echo "  make bench       : benchmark CSV / Parquet / Parquet partitionné + graphiques"
	@echo "  make stream      : émet le flux temps réel de démonstration (data/stream)"
	@echo "  make stream-all  : flux + tables HBase + job Spark Structured Streaming"
	@echo "  make test        : lance les tests Python"

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

build:
	$(COMPOSE) --profile jobs build

backend:
	cd backend && uvicorn app.main:app --host 0.0.0.0 --port $(BACKEND_PORT)

frontend:
	cd frontend && npm install && npm run dev

sample:
	python3 generator/generate.py --machines 12 --days 2 --interval 60 --output data/sample/raw --mode sample

full:
	python3 generator/generate.py --machines 200 --days 7 --interval 10 --output data/raw --mode full

load-hdfs:
	bash deploy/scripts/load_hdfs.sh

pig:
	bash deploy/scripts/run_pig.sh

mapreduce:
	bash deploy/scripts/run_mapreduce.sh

warehouse:
	bash deploy/scripts/run_warehouse.sh

quality-audit:
	bash deploy/scripts/run_quality_audit.sh

ml:
	bash deploy/scripts/run_ml.sh

score-batch:
	bash deploy/scripts/run_score_batch.sh

bench:
	bash deploy/scripts/run_benchmark.sh

stream:
	bash deploy/scripts/stream_demo.sh

stream-all:
	bash deploy/scripts/setup_hbase.sh
	bash deploy/scripts/stream_demo.sh
	bash deploy/scripts/run_streaming.sh

test:
	python3 -m pytest -q

clean:
	rm -rf data/raw data/stream data/clean data/stats data/warehouse data/checkpoints data/runtime models spark-warehouse metastore_db derby.log
