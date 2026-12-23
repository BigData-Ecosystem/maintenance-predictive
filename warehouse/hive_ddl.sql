-- Entrepôt Hive de la plateforme de maintenance prédictive (contrat V3).
-- Exécution : beeline -u jdbc:hive2://hiveserver2:10000 -f warehouse/hive_ddl.sql
-- Les chemins HDFS correspondent à la sortie de Pig (/projet/clean) et au
-- volume Parquet construit par warehouse/build_warehouse.py.
--
-- Contrat de schéma :
--   clean_parquet : machine_id, event_time, temperature, vibration, pression,
--                   panne + partition dt (yyyy-MM-dd)
--   machine_daily : 10 colonnes agrégées machine x jour (rows, panne_rows,
--                   moyennes/max/min capteurs)
-- Toute évolution de colonne doit être répercutée dans warehouse/contract.py,
-- warehouse/build_warehouse.py et les tests tests/test_warehouse.py.

CREATE DATABASE IF NOT EXISTS maintenance;
USE maintenance;

-- 1) Table externe sur le CSV nettoyé par Pig (TEXTFILE, en-tête ignoré)
CREATE EXTERNAL TABLE IF NOT EXISTS clean_csv_ext (
    machine_id STRING,
    event_time STRING,
    temperature DOUBLE,
    vibration DOUBLE,
    pression DOUBLE,
    panne INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/projet/clean'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- 2) Table Parquet partitionnée par date (dt = yyyy-MM-dd)
CREATE TABLE IF NOT EXISTS clean_parquet (
    machine_id STRING,
    event_time TIMESTAMP,
    temperature DOUBLE,
    vibration DOUBLE,
    pression DOUBLE,
    panne INT
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/projet/warehouse/clean_parquet';

SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;

INSERT OVERWRITE TABLE clean_parquet PARTITION (dt)
SELECT machine_id,
       CAST(event_time AS TIMESTAMP) AS event_time,
       temperature,
       vibration,
       pression,
       panne,
       TO_DATE(event_time) AS dt
FROM clean_csv_ext;

-- 3) Table agrégée Parquet par machine et par jour
CREATE TABLE IF NOT EXISTS machine_daily (
    machine_id STRING,
    dt STRING,
    rows BIGINT,
    panne_rows BIGINT,
    avg_temperature DOUBLE,
    max_temperature DOUBLE,
    avg_vibration DOUBLE,
    max_vibration DOUBLE,
    avg_pression DOUBLE,
    min_pression DOUBLE
)
STORED AS PARQUET
LOCATION '/projet/warehouse/machine_daily';

INSERT OVERWRITE TABLE machine_daily
SELECT machine_id,
       dt,
       COUNT(*) AS rows,
       SUM(CASE WHEN panne = 1 THEN 1 ELSE 0 END) AS panne_rows,
       ROUND(AVG(temperature), 3) AS avg_temperature,
       ROUND(MAX(temperature), 3) AS max_temperature,
       ROUND(AVG(vibration), 3) AS avg_vibration,
       ROUND(MAX(vibration), 3) AS max_vibration,
       ROUND(AVG(pression), 3) AS avg_pression,
       ROUND(MIN(pression), 3) AS min_pression
FROM clean_parquet
GROUP BY machine_id, dt;
