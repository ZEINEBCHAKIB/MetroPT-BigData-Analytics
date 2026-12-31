-- Phase 5 : comparaisons, classement des variables, signes précurseurs
-- Ligne de référence : failure_id = 'REF', phase = 'Normal'

-- === QUERY: kpi_phases ===
-- Calculé directement sur les mesures. attendu = durée de la phase / 10 s
WITH m AS (
  SELECT *, CASE WHEN failure_status='Normal' THEN 'REF' ELSE failure_id END AS fid FROM v_transitions
),
g AS (
  SELECT fid AS failure_id, failure_status AS phase, COUNT(*) AS n_mesures,
  AVG(TP2) AS TP2_mean, MIN(TP2) AS TP2_min, MAX(TP2) AS TP2_max, STDDEV_SAMP(TP2) AS TP2_std,
  AVG(TP3) AS TP3_mean, MIN(TP3) AS TP3_min, MAX(TP3) AS TP3_max, STDDEV_SAMP(TP3) AS TP3_std,
  AVG(H1) AS H1_mean, MIN(H1) AS H1_min, MAX(H1) AS H1_max, STDDEV_SAMP(H1) AS H1_std,
  AVG(DV_pressure) AS DV_pressure_mean, MIN(DV_pressure) AS DV_pressure_min, MAX(DV_pressure) AS DV_pressure_max, STDDEV_SAMP(DV_pressure) AS DV_pressure_std,
  AVG(Reservoirs) AS Reservoirs_mean, MIN(Reservoirs) AS Reservoirs_min, MAX(Reservoirs) AS Reservoirs_max, STDDEV_SAMP(Reservoirs) AS Reservoirs_std,
  AVG(Oil_temperature) AS Oil_temperature_mean, MIN(Oil_temperature) AS Oil_temperature_min, MAX(Oil_temperature) AS Oil_temperature_max, STDDEV_SAMP(Oil_temperature) AS Oil_temperature_std,
  AVG(Motor_current) AS Motor_current_mean, MIN(Motor_current) AS Motor_current_min, MAX(Motor_current) AS Motor_current_max, STDDEV_SAMP(Motor_current) AS Motor_current_std,
  100*AVG(COMP) AS COMP_pct_1,
  100*AVG(DV_eletric) AS DV_eletric_pct_1,
  100*AVG(Towers) AS Towers_pct_1,
  100*AVG(MPG) AS MPG_pct_1,
  100*AVG(LPS) AS LPS_pct_1,
  100*AVG(Pressure_switch) AS Pressure_switch_pct_1,
  100*AVG(Oil_level) AS Oil_level_pct_1,
  100*AVG(Caudal_impulses) AS Caudal_impulses_pct_1,
  SUM(act_LPS) AS LPS_activations, SUM(act_Oil_level) AS Oil_level_activations
  FROM m GROUP BY fid, failure_status
)
SELECT g.*,
  100*n_mesures / (CASE phase
     WHEN 'Failure' THEN (UNIX_TIMESTAMP(p.end_exclusive)-UNIX_TIMESTAMP(p.start_time))/10
     WHEN 'Normal' THEN NULL ELSE 8640 END) AS coverage_pct,
  LPS_activations / (n_mesures*10/3600) AS LPS_par_heure,
  Oil_level_activations / (n_mesures*10/3600) AS Oil_level_par_heure
FROM g LEFT JOIN v_pannes p ON g.failure_id = p.failure_id;

-- === QUERY: kpi_ecarts ===
-- DV_eletric = taux de charge (%). Son écart-type est celui d'un signal 0/1 ramené en %.
WITH phases AS (SELECT failure_id, phase, 'TP2' AS variable, CAST(TP2_mean AS DOUBLE) AS valeur_phase FROM v_phases UNION ALL SELECT failure_id, phase, 'TP3' AS variable, CAST(TP3_mean AS DOUBLE) AS valeur_phase FROM v_phases UNION ALL SELECT failure_id, phase, 'H1' AS variable, CAST(H1_mean AS DOUBLE) AS valeur_phase FROM v_phases UNION ALL SELECT failure_id, phase, 'DV_pressure' AS variable, CAST(DV_pressure_mean AS DOUBLE) AS valeur_phase FROM v_phases UNION ALL SELECT failure_id, phase, 'Reservoirs' AS variable, CAST(Reservoirs_mean AS DOUBLE) AS valeur_phase FROM v_phases UNION ALL SELECT failure_id, phase, 'Oil_temperature' AS variable, CAST(Oil_temperature_mean AS DOUBLE) AS valeur_phase FROM v_phases UNION ALL SELECT failure_id, phase, 'Motor_current' AS variable, CAST(Motor_current_mean AS DOUBLE) AS valeur_phase FROM v_phases UNION ALL SELECT failure_id, phase, 'DV_eletric', CAST(DV_eletric_pct_1 AS DOUBLE) FROM v_phases),
ref AS (
  SELECT stack(8, 'TP2', STRUCT(CAST(AVG(TP2) AS DOUBLE) AS m, CAST(STDDEV_SAMP(TP2) AS DOUBLE) AS s), 'TP3', STRUCT(CAST(AVG(TP3) AS DOUBLE) AS m, CAST(STDDEV_SAMP(TP3) AS DOUBLE) AS s), 'H1', STRUCT(CAST(AVG(H1) AS DOUBLE) AS m, CAST(STDDEV_SAMP(H1) AS DOUBLE) AS s), 'DV_pressure', STRUCT(CAST(AVG(DV_pressure) AS DOUBLE) AS m, CAST(STDDEV_SAMP(DV_pressure) AS DOUBLE) AS s), 'Reservoirs', STRUCT(CAST(AVG(Reservoirs) AS DOUBLE) AS m, CAST(STDDEV_SAMP(Reservoirs) AS DOUBLE) AS s), 'Oil_temperature', STRUCT(CAST(AVG(Oil_temperature) AS DOUBLE) AS m, CAST(STDDEV_SAMP(Oil_temperature) AS DOUBLE) AS s), 'Motor_current', STRUCT(CAST(AVG(Motor_current) AS DOUBLE) AS m, CAST(STDDEV_SAMP(Motor_current) AS DOUBLE) AS s), 'DV_eletric', STRUCT(CAST(AVG(DV_eletric) AS DOUBLE) AS m, CAST(STDDEV_SAMP(DV_eletric) AS DOUBLE) AS s)) AS (variable, r)
  FROM v_annotated WHERE failure_status='Normal'
),
ref2 AS (
  SELECT variable,
    r.m * IF(variable='DV_eletric',100,1) AS valeur_normale,
    r.s * IF(variable='DV_eletric',100,1) AS ecart_type_normal
  FROM ref
)
SELECT p.failure_id, p.phase, p.variable, p.valeur_phase, n.valeur_normale, n.ecart_type_normal,
  p.valeur_phase - n.valeur_normale AS ecart_absolu,
  CASE WHEN ABS(n.valeur_normale) >= 0.1
       THEN 100*(p.valeur_phase - n.valeur_normale)/ABS(n.valeur_normale) END AS ecart_relatif_pct,
  (p.valeur_phase - n.valeur_normale)/NULLIF(n.ecart_type_normal,0) AS ecart_standardise
FROM phases p LEFT JOIN ref2 n ON p.variable = n.variable
WHERE p.failure_id <> 'REF';

-- === QUERY: kpi_precursors ===
-- Heure relative au début de panne : -24 ... -1 avant, 0 et plus pendant
WITH h AS (
  SELECT a.failure_id,
    CAST(FLOOR((UNIX_TIMESTAMP(a.timestamp)-UNIX_TIMESTAMP(p.start_time))/3600) AS INT) AS heure_rel,
    TP2, TP3, H1, DV_pressure, Reservoirs, Oil_temperature, Motor_current, DV_eletric
  FROM v_annotated a JOIN v_pannes p ON a.failure_id = p.failure_id
  WHERE a.failure_status IN ('Before_Failure','Failure')
),
g AS (
  SELECT failure_id, heure_rel, COUNT(*) AS n_mesures, CAST(AVG(TP2) AS DOUBLE) AS TP2, CAST(AVG(TP3) AS DOUBLE) AS TP3, CAST(AVG(H1) AS DOUBLE) AS H1, CAST(AVG(DV_pressure) AS DOUBLE) AS DV_pressure, CAST(AVG(Reservoirs) AS DOUBLE) AS Reservoirs, CAST(AVG(Oil_temperature) AS DOUBLE) AS Oil_temperature, CAST(AVG(Motor_current) AS DOUBLE) AS Motor_current, CAST(AVG(DV_eletric) AS DOUBLE) AS DV_eletric
  FROM h GROUP BY failure_id, heure_rel
),
l AS (
  SELECT failure_id, heure_rel, n_mesures, stack(8, 'TP2', TP2, 'TP3', TP3, 'H1', H1, 'DV_pressure', DV_pressure, 'Reservoirs', Reservoirs, 'Oil_temperature', Oil_temperature, 'Motor_current', Motor_current, 'DV_eletric', DV_eletric) AS (variable, valeur) FROM g
)
SELECT l.failure_id, l.heure_rel, l.n_mesures, l.variable,
  l.valeur * IF(l.variable='DV_eletric',100,1) AS valeur,
  n.valeur_normale,
  (l.valeur * IF(l.variable='DV_eletric',100,1) - n.valeur_normale)/NULLIF(n.ecart_type_normal,0) AS ecart_standardise
FROM l JOIN (SELECT DISTINCT variable, valeur_normale, ecart_type_normal FROM v_ecarts) n ON l.variable=n.variable;

-- === QUERY: kpi_signes ===
-- Choix du projet : écart notable si |écart standardisé| >= 1 dans les 24 h avant la panne
SELECT variable,
  COUNT(*) AS nb_pannes_observees,
  SUM(IF(ecart_standardise >= 1, 1, 0)) AS nb_en_hausse,
  SUM(IF(ecart_standardise <= -1, 1, 0)) AS nb_en_baisse
FROM v_ecarts WHERE phase='Before_Failure' GROUP BY variable;

-- === QUERY: kpi_cycle ===
-- En charge (DV_eletric=1) contre hors charge
SELECT CASE WHEN failure_status='Normal' THEN 'REF' ELSE failure_id END AS failure_id,
  failure_status AS phase, DV_eletric AS en_charge, COUNT(*) AS n_mesures,
  AVG(Motor_current) AS Motor_current_mean, AVG(TP2) AS TP2_mean,
  AVG(TP3) AS TP3_mean, AVG(Reservoirs) AS Reservoirs_mean
FROM v_annotated
GROUP BY 1, 2, 3;
