-- ============================================================
-- Nettoyage Pig de l'historique brut (/projet/raw -> /projet/clean)
-- Supprime : entête CSV, lignes incomplètes, valeurs impossibles/doublons
-- Usage :
--   pig -param input=/projet/raw -param clean=/projet/clean \
--       -param counts=/projet/counts -f /app/pig/clean.pig
-- ============================================================

%default input '/projet/raw'
%default clean '/projet/clean'
%default counts '/projet/counts'

raw = LOAD '$input' USING PigStorage(',') AS (
    machine_id:chararray,
    event_time:chararray,
    temperature:double,
    vibration:double,
    pression:double,
    panne:int
);

-- 1) Retirer l'entête, les identifiants/temps nuls et le format d'identifiant invalide
not_header = FILTER raw BY
    machine_id IS NOT NULL AND machine_id != 'machine_id'
    AND REGEX_EXTRACT(machine_id, '^M[0-9]+$', 0) IS NOT NULL
    AND event_time IS NOT NULL AND SIZE(event_time) >= 19
    AND REGEX_EXTRACT(event_time, '^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}', 0) IS NOT NULL;

-- 2) Lignes complètes et physiquement plausibles
typed = FOREACH not_header GENERATE
    machine_id,
    event_time,
    temperature,
    vibration,
    pression,
    panne;

valid = FILTER typed BY
    temperature IS NOT NULL AND
    vibration IS NOT NULL AND
    pression IS NOT NULL AND
    panne IS NOT NULL AND
    temperature >= -20.0 AND temperature <= 200.0 AND
    vibration >= 0.0 AND vibration <= 100.0 AND
    pression >= 0.0 AND pression <= 20.0 AND
    (panne == 0 OR panne == 1);

-- 3) Supprimer les doublons exacts (DISTINCT sur toutes les colonnes)
dedup = DISTINCT valid;

-- 4) Comptages avant / après pour le rapport
raw_count = FOREACH (GROUP not_header ALL) GENERATE COUNT(not_header) AS raw_rows;
valid_count = FOREACH (GROUP valid ALL) GENERATE COUNT(valid) AS valid_rows;
clean_count = FOREACH (GROUP dedup ALL) GENERATE COUNT(dedup) AS clean_rows;

STORE raw_count INTO '$counts/raw' USING PigStorage(',');
STORE valid_count INTO '$counts/valid' USING PigStorage(',');
STORE clean_count INTO '$counts/clean' USING PigStorage(',');
STORE dedup INTO '$clean' USING PigStorage(',');
