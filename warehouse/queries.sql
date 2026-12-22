-- @name daily_overview
-- @title Vue quotidienne du parc
-- @description Mesures, machines actives, pannes et moyennes capteurs par jour
SELECT dt,
       COUNT(*) AS measures,
       COUNT(DISTINCT machine_id) AS machines,
       SUM(CASE WHEN panne = 1 THEN 1 ELSE 0 END) AS failure_measures,
       ROUND(AVG(temperature), 2) AS avg_temperature,
       ROUND(MAX(temperature), 2) AS max_temperature,
       ROUND(AVG(vibration), 2) AS avg_vibration,
       ROUND(AVG(pression), 2) AS avg_pression
FROM clean_parquet
GROUP BY dt
ORDER BY dt;

-- @name threshold_exceedance
-- @title Dépassements de seuils par jour
-- @description Mesures au-dessus des seuils d'alerte (85 °C, 7 mm/s, 3,2 bar)
SELECT dt,
       SUM(CASE WHEN temperature > 85 THEN 1 ELSE 0 END) AS high_temperature,
       SUM(CASE WHEN vibration > 7 THEN 1 ELSE 0 END) AS high_vibration,
       SUM(CASE WHEN pression < 3.2 THEN 1 ELSE 0 END) AS low_pressure,
       SUM(CASE WHEN temperature > 85 OR vibration > 7 OR pression < 3.2 THEN 1 ELSE 0 END) AS alert_measures,
       SUM(CASE WHEN panne = 1 THEN 1 ELSE 0 END) AS failure_measures
FROM clean_parquet
GROUP BY dt
ORDER BY dt;

-- @name machine_risk_ranking
-- @title Top 15 machines les plus exposées
-- @description Classement par nombre de mesures en panne puis température maximale
SELECT machine_id,
       COUNT(*) AS measures,
       SUM(CASE WHEN panne = 1 THEN 1 ELSE 0 END) AS failure_measures,
       ROUND(AVG(temperature), 2) AS avg_temperature,
       ROUND(MAX(temperature), 2) AS max_temperature,
       ROUND(AVG(vibration), 2) AS avg_vibration,
       ROUND(MAX(vibration), 2) AS max_vibration,
       ROUND(AVG(pression), 2) AS avg_pression,
       COUNT(DISTINCT CASE WHEN panne = 1 THEN dt END) AS failure_days
FROM clean_parquet
GROUP BY machine_id
ORDER BY failure_measures DESC, max_temperature DESC, machine_id
LIMIT 15;

-- @name hourly_failure_profile
-- @title Profil horaire des pannes et des capteurs
-- @description Agrégation par heure de la journée (0-23) pour repérer les pics
SELECT HOUR(event_time) AS hour_of_day,
       COUNT(*) AS measures,
       SUM(CASE WHEN panne = 1 THEN 1 ELSE 0 END) AS failure_measures,
       ROUND(AVG(temperature), 2) AS avg_temperature,
       ROUND(AVG(vibration), 2) AS avg_vibration,
       ROUND(AVG(pression), 2) AS avg_pression
FROM clean_parquet
GROUP BY HOUR(event_time)
ORDER BY hour_of_day;

-- @name sensor_correlations
-- @title Corrélations entre capteurs par jour
-- @description Coefficient de Pearson température / vibration / pression
SELECT dt,
       ROUND(CORR(temperature, vibration), 3) AS corr_temperature_vibration,
       ROUND(CORR(temperature, pression), 3) AS corr_temperature_pression,
       ROUND(CORR(vibration, pression), 3) AS corr_vibration_pression
FROM clean_parquet
GROUP BY dt
ORDER BY dt;

-- @name machine_daily_failures
-- @title Machines-jours avec panne (table agrégée machine_daily)
-- @description Lecture de la table Parquet machine_daily, top 20 par jours en panne
SELECT machine_id,
       dt,
       rows AS measures,
       panne_rows AS failure_measures,
       avg_temperature,
       max_vibration,
       avg_pression
FROM machine_daily
WHERE panne_rows > 0
ORDER BY panne_rows DESC, avg_temperature DESC
LIMIT 20;
