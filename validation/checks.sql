-- Consultas de reconciliación. Con dbt los nombres de tablas son IDÉNTICOS en los tres destinos
-- (DuckDB local, BigQuery, Fabric Warehouse): schema.modelo. Solo cambia el tipo numérico:
--   DuckDB: DOUBLE   ·   BigQuery: FLOAT64   ·   T-SQL (Fabric): FLOAT
SELECT 'nb_colonnes' AS metric, CAST(COUNT(*) AS DOUBLE) AS value FROM silver.stg_colonnes
UNION ALL
SELECT 'nb_decheteries', CAST(COUNT(*) AS DOUBLE) FROM silver.stg_decheteries
UNION ALL
SELECT 'nb_lignes_tonnages_brut', CAST(COUNT(*) AS DOUBLE) FROM silver.stg_tonnages
UNION ALL
SELECT 'tonnes_total_toutes_annees', ROUND(SUM(tonnes_total), 2) FROM gold.kpi_valorisation_annuelle
UNION ALL
SELECT 'taux_valorisation_global', ROUND(SUM(tonnes_valorisees) / SUM(tonnes_total), 4) FROM gold.kpi_valorisation_annuelle
UNION ALL
SELECT 'distance_moy_decheterie_m', ROUND(AVG(distance_decheterie_m), 0) FROM gold.colonnes_geo
UNION ALL
SELECT 'nb_colonnes_a_plus_de_3km', CAST(SUM(CASE WHEN distance_decheterie_m > 3000 THEN 1 ELSE 0 END) AS DOUBLE) FROM gold.colonnes_geo;
-- Diferencia esperada BigQuery vs resto en distancias: ST_DISTANCE (esferoide WGS84) vs Haversine (esfera)
-- ~0.3 % -> usar --tol 0.005 o documentarla como diferencia aceptada.
