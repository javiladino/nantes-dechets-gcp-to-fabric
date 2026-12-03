# 5. Plan de migración (pipeline, logs, dashboards)

```mermaid
flowchart LR
    F0[0 · Discovery<br/>inventario] --> F1[1 · Fundaciones<br/>workspace, capacidad,<br/>seguridad, Git]
    F1 --> F2[2 · Datos históricos<br/>BQ export → GCS →<br/>Shortcut/Copy OneLake]
    F2 --> F3[3 · Pipeline<br/>reescritura SQL,<br/>notebooks, orquestación]
    F3 --> F4[4 · Logs y<br/>monitoring]
    F4 --> F5[5 · Dashboards<br/>Power BI]
    F5 --> F6[6 · Run paralelo<br/>reconciliación]
    F6 --> F7[7 · Cutover y<br/>decommission GCP]
```

## Fase 0 — Discovery (lo primero que hay que pedir al cliente)
- **Inventario BigQuery**: `INFORMATION_SCHEMA.TABLES`, `.COLUMNS`, `.JOBS_BY_PROJECT` (qué consultas corren, cuánto escanean, quién las lanza).
- **Scheduled queries / DTS**: `bq ls --transfer_config --transfer_location=EU`.
- **Orquestación**: ¿Cloud Scheduler, Composer (Airflow), Workflows, Cloud Functions?
- **Logs**: ¿qué se entiende por "logs"? (a) logs de aplicación del pipeline, (b) *datos* que son logs (eventos, telemetría IoT de contadores…), (c) audit logs. Cada uno se migra distinto.
- **Looker Studio**: lista de informes, fuentes, campos calculados, modo de credenciales, usuarios, frecuencia de uso (¿se migra todo o se racionaliza?).
- Volumetría, frecuencia, SLA, RGPD (datos personales, residencia UE).

```sql
-- Ejemplo: tablas más usadas y bytes escaneados (30 días)
SELECT referenced_table.table_id, COUNT(*) AS n_jobs, SUM(total_bytes_processed)/1e9 AS gb
FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT, UNNEST(referenced_tables) AS referenced_table
WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
GROUP BY 1 ORDER BY n_jobs DESC;
```

## Fase 2 — Datos históricos
1. `EXPORT DATA OPTIONS(uri='gs://…/export/tabla/*.parquet', format='PARQUET')` desde BigQuery.
2. En el Lakehouse: **Shortcut** a GCS (HMAC key de una SA con `storage.objectViewer`) → los Parquet aparecen en `Files/` sin copiar.
3. `spark.read.parquet(...).write.saveAsTable(...)` para materializar en Delta (o Copy activity).
4. Cuidado con tipos: `NUMERIC/BIGNUMERIC`, `GEOGRAPHY` (exportar `ST_ASTEXT`/lat-lon), `STRUCT/ARRAY` anidados, `TIMESTAMP` (UTC).
5. **Egress**: salida de datos de GCP se factura (€/GB) → estimar con el inventario.

## Fase 3 — Pipeline
- Traducir SQL (ver chuleta en docs/04). Mantener la arquitectura medallion.
- Sustituir dependencias por horario por dependencias `Succeeded` en el Data Pipeline.
- Idempotencia: escrituras `overwrite` por partición; parámetro `run_date` para re-ejecutar días concretos (backfill).
- Secretos en Key Vault; conexiones con Service Principal / Workspace Identity.

## Fase 4 — Logs
| Tipo de log | Origen GCP | Destino Fabric |
|---|---|---|
| Estado de ejecuciones (operacional) | Cloud Run executions, DTS run history | Monitoring Hub (automático) |
| Logs de negocio del pipeline (filas, errores) | Cloud Logging → sink BQ `ops_logs` | Tabla Delta `ops_pipeline_log` (escrita por notebook) |
| Histórico de logs | Tablas `ops_logs` en BQ | Export Parquet → Lakehouse (si hay requisito de retención) |
| Logs de plataforma / auditoría | Cloud Audit Logs | Workspace Monitoring (Eventhouse/KQL), Purview audit |
| Logs como **datos** (eventos, IoT) | Pub/Sub → BQ | **Eventstream → Eventhouse (KQL)** — Real-Time Intelligence |

Alertas: log-based metric + alert policy → Activator sobre `ops_pipeline_log` o activity Outlook/Teams en rama `Failed`.

## Fase 5 — Dashboards
1. Capturas y lista de visuales/filtros/campos calculados de cada informe Looker.
2. Modelo estrella en el semantic model (hechos: tonnages, colonnes; dims: déchèterie, commune, flux, año).
3. Traducir campos calculados → DAX. Validar visual a visual con los mismos filtros.
4. Seguridad: RLS si aplica; publicar en una **App** de Power BI para los usuarios.

## Fase 6 — Run paralelo y reconciliación

![Reconciliación 0 KO](img/reconciliation_0_ko.png)
*Reconciliación BigQuery vs Fabric: 0 diferencias en 7 métricas.*

- Ambos pipelines corren N días. `validation/checks.sql` en ambos lados → `validation/compare.py` (falla si hay diferencias).
- Diferencias aceptables documentadas (p.ej. `ST_DISTANCE` esferoide vs Haversine ≈ 0.3 %).
- Criterios de aceptación firmados por negocio antes del cutover.

## Fase 7 — Cutover
Apagar Cloud Scheduler → último run GCP → run Fabric → redirigir usuarios a la App Power BI → mantener GCP en solo lectura X semanas → `terraform destroy`.

## Riesgos típicos
| Riesgo | Mitigación |
|---|---|
| Dialecto SQL / funciones sin equivalente (GEOGRAPHY, ML.*, UDF JS) | Inventario temprano, PoC de las consultas más complejas |
| Coste de capacidad Fabric mal dimensionado | Empezar en trial/F2, medir con Capacity Metrics app |
| Throttling de capacidad por informes pesados | Direct Lake + agregaciones gold, V-Order, OPTIMIZE |
| Credenciales Looker "propietario" ocultan problemas de permisos | Definir modelo de acceso Power BI desde el inicio |
| Logs: expectativa de "lo mismo que Cloud Logging" | Aclarar en discovery; diseñar tabla de logs propia |
| Egress GCP | Estimar volumen; migrar solo lo necesario |
