-- Observabilidad: el Log Router sink escribe los logs de Cloud Run en el dataset ops_logs.
-- Con use_partitioned_tables=true la tabla se llama run_googleapis_com_stdout (particionada por día).
-- Los campos del JSON impreso por main.py quedan en jsonPayload.*

-- El sink crea las columnas de jsonPayload a medida que aparecen campos nuevos: un campo que solo
-- existe en errores (error) no existe hasta el primer fallo. Por eso se lee el payload como JSON:
-- la vista no se rompe por la evolución del esquema.
CREATE OR REPLACE VIEW `${project}.ops_logs.v_pipeline_runs` AS
WITH l AS (
  SELECT timestamp, severity, resource.labels.job_name AS job_name, TO_JSON_STRING(jsonPayload) AS p
  FROM `${project}.ops_logs.run_googleapis_com_stdout`
)
SELECT
  timestamp,
  severity,
  JSON_VALUE(p, '$.run_id')                            AS run_id,
  JSON_VALUE(p, '$.message')                           AS message,
  JSON_VALUE(p, '$.dataset')                           AS dataset,
  SAFE_CAST(JSON_VALUE(p, '$.rows') AS INT64)          AS nb_rows,  -- "rows" es palabra reservada
  SAFE_CAST(JSON_VALUE(p, '$.duration_s') AS FLOAT64)  AS duration_s,
  JSON_VALUE(p, '$.status')                            AS status,
  JSON_VALUE(p, '$.error')                             AS error,
  job_name
FROM l
WHERE JSON_VALUE(p, '$.pipeline') = 'nantes-dechets';

-- Resumen por ejecución (para la página "Observabilidad" del dashboard)
CREATE OR REPLACE VIEW `${project}.ops_logs.v_runs_summary` AS
SELECT
  run_id,
  MIN(timestamp)                                   AS started_at,
  MAX(timestamp)                                   AS finished_at,
  MAX(IF(message = 'run finished', status, NULL))  AS status,
  SUM(IF(message = 'dataset ingested', nb_rows, 0))   AS rows_ingested,
  COUNTIF(severity = 'ERROR')                      AS nb_errors,
  COUNTIF(severity = 'WARNING')                    AS nb_warnings
FROM `${project}.ops_logs.v_pipeline_runs`
GROUP BY run_id;
