-- Resumen por ejecución de la ingesta (equivalente Fabric de ops_logs.v_runs_summary en BigQuery).
-- Se materializa en el Warehouse (gold) para que el modelo semántico Direct Lake lo lea junto al resto:
-- un modelo Direct Lake solo puede apuntar a un elemento (aquí, el Warehouse), no al Lakehouse.
{{ config(materialized='table', enabled=(target.type == 'fabric')) }}

SELECT
    run_id,
    MIN(ts)                                                              AS started_at,
    MAX(ts)                                                              AS finished_at,
    MAX(CASE WHEN message = 'run finished' THEN status END)              AS status,
    SUM(CASE WHEN message = 'dataset ingested' THEN rows ELSE 0 END)     AS rows_ingested,
    SUM(CASE WHEN severity = 'ERROR' THEN 1 ELSE 0 END)                  AS nb_errors,
    SUM(CASE WHEN severity = 'WARNING' THEN 1 ELSE 0 END)                AS nb_warnings
FROM {{ source('ops', 'ops_pipeline_log') }}
WHERE pipeline = 'nantes-dechets'
GROUP BY run_id
