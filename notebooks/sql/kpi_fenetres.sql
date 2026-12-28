-- Requêtes Spark SQL pour la Phase 4 (Personne 1) :
-- KPI généraux, préparation des transitions (LAG) et fenêtres temporelles (fixes 15 min et glissantes 15 min / 5 min).
-- Chaque bloc est délimité par "-- === QUERY: <nom> ===" afin d'être exécuté un par un via spark.sql(...).

-- === QUERY: kpi_global ===
SELECT
    COUNT(*) AS n_mesures,
    MIN(timestamp) AS date_debut,
    MAX(timestamp) AS date_fin,
    COUNT(DISTINCT failure_id) AS nb_pannes,
    ROUND(
        (SELECT SUM(UNIX_TIMESTAMP(end_exclusive) - UNIX_TIMESTAMP(start_time)) / 3600.0 FROM v_pannes),
        2
    ) AS duree_totale_pannes_h,
    SUM(CASE WHEN failure_status = 'Failure' THEN 1 ELSE 0 END) AS n_mesures_en_panne,
    ROUND(
        100.0 * SUM(CASE WHEN failure_status = 'Failure' THEN 1 ELSE 0 END) / COUNT(*),
        4
    ) AS taux_mesures_en_panne_pct
FROM v_annotated;

-- === QUERY: kpi_statuts ===
SELECT
    failure_status,
    COUNT(*) AS n_mesures,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 4) AS pct_mesures
FROM v_annotated
GROUP BY failure_status
ORDER BY n_mesures DESC;

-- === QUERY: v_transitions ===
-- Calcul des transitions (0->1 et changements d'état) sur la série complète AVANT le fenêtrage.
-- Partitionnement par jour + raccord minuit via la table des bornes journalières v_daily_last_signals
-- pour éviter de tout ramener dans une seule partition.
WITH base_jour AS (
    SELECT
        *,
        TO_DATE(timestamp) AS jour,
        LAG(LPS) OVER (PARTITION BY TO_DATE(timestamp) ORDER BY timestamp) AS prev_LPS_jour,
        LAG(Pressure_switch) OVER (PARTITION BY TO_DATE(timestamp) ORDER BY timestamp) AS prev_Pressure_switch_jour,
        LAG(Oil_level) OVER (PARTITION BY TO_DATE(timestamp) ORDER BY timestamp) AS prev_Oil_level_jour,
        LAG(MPG) OVER (PARTITION BY TO_DATE(timestamp) ORDER BY timestamp) AS prev_MPG_jour,
        LAG(Towers) OVER (PARTITION BY TO_DATE(timestamp) ORDER BY timestamp) AS prev_Towers_jour,
        LAG(Caudal_impulses) OVER (PARTITION BY TO_DATE(timestamp) ORDER BY timestamp) AS prev_Caudal_impulses_jour
    FROM v_annotated
),
raccord_minuit AS (
    SELECT
        b.*,
        COALESCE(b.prev_LPS_jour, d.prev_day_LPS) AS prev_LPS,
        COALESCE(b.prev_Pressure_switch_jour, d.prev_day_Pressure_switch) AS prev_Pressure_switch,
        COALESCE(b.prev_Oil_level_jour, d.prev_day_Oil_level) AS prev_Oil_level,
        COALESCE(b.prev_MPG_jour, d.prev_day_MPG) AS prev_MPG,
        COALESCE(b.prev_Towers_jour, d.prev_day_Towers) AS prev_Towers,
        COALESCE(b.prev_Caudal_impulses_jour, d.prev_day_Caudal_impulses) AS prev_Caudal_impulses
    FROM base_jour b
    LEFT JOIN v_daily_prev_signals d
        ON b.jour = d.jour
)
SELECT
    record_index,
    timestamp,
    gap_sec,
    failure_status,
    failure_id,
    TP2, TP3, H1, DV_pressure, Reservoirs, Oil_temperature, Motor_current,
    COMP, DV_eletric, Towers, MPG, LPS, Pressure_switch, Oil_level, Caudal_impulses,
    -- Activations (transition 0 -> 1), ignorées après un trou > 60s ou sur la 1ère mesure
    CASE WHEN gap_sec IS NOT NULL AND gap_sec <= 60 AND prev_LPS = 0 AND LPS = 1 THEN 1 ELSE 0 END AS act_LPS,
    CASE WHEN gap_sec IS NOT NULL AND gap_sec <= 60 AND prev_Pressure_switch = 0 AND Pressure_switch = 1 THEN 1 ELSE 0 END AS act_Pressure_switch,
    CASE WHEN gap_sec IS NOT NULL AND gap_sec <= 60 AND prev_Oil_level = 0 AND Oil_level = 1 THEN 1 ELSE 0 END AS act_Oil_level,
    -- Changements d'état (toute transition 0->1 ou 1->0), ignorés après un trou > 60s ou sur la 1ère mesure
    CASE WHEN gap_sec IS NOT NULL AND gap_sec <= 60 AND prev_MPG IS NOT NULL AND prev_MPG != MPG THEN 1 ELSE 0 END AS chg_MPG,
    CASE WHEN gap_sec IS NOT NULL AND gap_sec <= 60 AND prev_Towers IS NOT NULL AND prev_Towers != Towers THEN 1 ELSE 0 END AS chg_Towers,
    CASE WHEN gap_sec IS NOT NULL AND gap_sec <= 60 AND prev_Caudal_impulses IS NOT NULL AND prev_Caudal_impulses != Caudal_impulses THEN 1 ELSE 0 END AS chg_Caudal_impulses
FROM raccord_minuit;

-- === QUERY: kpi_15min ===
-- Fenêtres fixes de 15 minutes (90 mesures attendues à raison d'une mesure / 10 s)
WITH win AS (
    SELECT *, window(timestamp, '15 minutes') AS w
    FROM v_transitions
)
SELECT
    w.start AS window_start,
    w.end AS window_end,
    failure_status,
    failure_id,
    COUNT(*) AS n_mesures,
    ROUND(100.0 * COUNT(*) / 90.0, 2) AS coverage_pct,
    CASE WHEN (100.0 * COUNT(*) / 90.0) < 80.0 THEN true ELSE false END AS is_incomplete,
    -- Variables analogiques
    AVG(TP2) AS TP2_mean, MIN(TP2) AS TP2_min, MAX(TP2) AS TP2_max,
    AVG(TP3) AS TP3_mean, MIN(TP3) AS TP3_min, MAX(TP3) AS TP3_max,
    AVG(DV_pressure) AS DV_pressure_mean, MIN(DV_pressure) AS DV_pressure_min, MAX(DV_pressure) AS DV_pressure_max,
    AVG(H1) AS H1_mean, STDDEV_SAMP(H1) AS H1_std,
    AVG(Reservoirs) AS Reservoirs_mean, MIN(Reservoirs) AS Reservoirs_min, MAX(Reservoirs) AS Reservoirs_max, STDDEV_SAMP(Reservoirs) AS Reservoirs_std,
    AVG(Oil_temperature) AS Oil_temperature_mean, MAX(Oil_temperature) AS Oil_temperature_max,
    AVG(Motor_current) AS Motor_current_mean, MAX(Motor_current) AS Motor_current_max, STDDEV_SAMP(Motor_current) AS Motor_current_std,
    -- Signaux numériques (% à 1)
    ROUND(100.0 * AVG(COMP), 2) AS COMP_pct_1,
    ROUND(100.0 * AVG(DV_eletric), 2) AS DV_eletric_pct_1,
    ROUND(100.0 * AVG(Towers), 2) AS Towers_pct_1,
    ROUND(100.0 * AVG(MPG), 2) AS MPG_pct_1,
    ROUND(100.0 * AVG(LPS), 2) AS LPS_pct_1,
    ROUND(100.0 * AVG(Pressure_switch), 2) AS Pressure_switch_pct_1,
    ROUND(100.0 * AVG(Oil_level), 2) AS Oil_level_pct_1,
    ROUND(100.0 * AVG(Caudal_impulses), 2) AS Caudal_impulses_pct_1,
    -- Activations et changements d'état
    SUM(act_LPS) AS LPS_activations,
    SUM(act_Pressure_switch) AS Pressure_switch_activations,
    SUM(act_Oil_level) AS Oil_level_activations,
    SUM(chg_MPG) AS MPG_changements,
    SUM(chg_Towers) AS Towers_changements,
    SUM(chg_Caudal_impulses) AS Caudal_impulses_changements
FROM win
GROUP BY w, failure_status, failure_id;

-- === QUERY: kpi_sliding ===
-- Fenêtres glissantes de 15 minutes avec pas de 5 minutes (ne pas additionner leurs comptages !)
WITH win AS (
    SELECT *, window(timestamp, '15 minutes', '5 minutes') AS w
    FROM v_transitions
)
SELECT
    w.start AS window_start,
    w.end AS window_end,
    failure_status,
    failure_id,
    COUNT(*) AS n_mesures,
    ROUND(100.0 * COUNT(*) / 90.0, 2) AS coverage_pct,
    CASE WHEN (100.0 * COUNT(*) / 90.0) < 80.0 THEN true ELSE false END AS is_incomplete,
    -- Variables analogiques
    AVG(TP2) AS TP2_mean, MIN(TP2) AS TP2_min, MAX(TP2) AS TP2_max,
    AVG(TP3) AS TP3_mean, MIN(TP3) AS TP3_min, MAX(TP3) AS TP3_max,
    AVG(DV_pressure) AS DV_pressure_mean, MIN(DV_pressure) AS DV_pressure_min, MAX(DV_pressure) AS DV_pressure_max,
    AVG(H1) AS H1_mean, STDDEV_SAMP(H1) AS H1_std,
    AVG(Reservoirs) AS Reservoirs_mean, MIN(Reservoirs) AS Reservoirs_min, MAX(Reservoirs) AS Reservoirs_max, STDDEV_SAMP(Reservoirs) AS Reservoirs_std,
    AVG(Oil_temperature) AS Oil_temperature_mean, MAX(Oil_temperature) AS Oil_temperature_max,
    AVG(Motor_current) AS Motor_current_mean, MAX(Motor_current) AS Motor_current_max, STDDEV_SAMP(Motor_current) AS Motor_current_std,
    -- Signaux numériques (% à 1)
    ROUND(100.0 * AVG(COMP), 2) AS COMP_pct_1,
    ROUND(100.0 * AVG(DV_eletric), 2) AS DV_eletric_pct_1,
    ROUND(100.0 * AVG(Towers), 2) AS Towers_pct_1,
    ROUND(100.0 * AVG(MPG), 2) AS MPG_pct_1,
    ROUND(100.0 * AVG(LPS), 2) AS LPS_pct_1,
    ROUND(100.0 * AVG(Pressure_switch), 2) AS Pressure_switch_pct_1,
    ROUND(100.0 * AVG(Oil_level), 2) AS Oil_level_pct_1,
    ROUND(100.0 * AVG(Caudal_impulses), 2) AS Caudal_impulses_pct_1,
    -- Activations et changements d'état
    SUM(act_LPS) AS LPS_activations,
    SUM(act_Pressure_switch) AS Pressure_switch_activations,
    SUM(act_Oil_level) AS Oil_level_activations,
    SUM(chg_MPG) AS MPG_changements,
    SUM(chg_Towers) AS Towers_changements,
    SUM(chg_Caudal_impulses) AS Caudal_impulses_changements
FROM win
GROUP BY w, failure_status, failure_id;
