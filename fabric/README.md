# Lado Fabric — puesta en marcha (trial de 60 días)

## 1. Workspace y Lakehouse
1. app.fabric.microsoft.com → activar **trial de Fabric** (perfil → Start trial).
2. Crear workspace `ws-dechets-dev` (asignado a la capacidad trial).
3. Nuevo **Lakehouse** `lh_dechets` (activar *schemas* es opcional).

## 2. (Opcional, simula migración) Shortcut a GCS
Lakehouse → `Files` → **New shortcut → Google Cloud Storage**:
- URL: `https://<bucket>.storage.googleapis.com`
- Credenciales: HMAC key de una SA con `roles/storage.objectViewer` (GCS → Settings → Interoperability).
- Sub-path: `raw` → el contenido de GCS aparece en `Files/raw` sin copiarse. El notebook de bronze y dbt funcionan igual.

## 3. Notebook de ingesta (raw + bronze)
Importar `notebooks/01_ingest_api.py`. Marcar la celda de parámetros (`run_date`, `run_id`) como **Toggle parameter cell** y adjuntar `lh_dechets`.
Escribe `Files/raw/...`, las tablas Delta **bronze** (`colonnes_apport_volontaire`, `decheteries_ecopoints`, `tonnages_decheteries`, con lat/lon aplanados) y `ops_pipeline_log`.

## 4. Warehouse + dbt (silver/gold)
1. Crear **Warehouse** `wh_dechets` en el mismo workspace.
2. Service Principal (Entra ID) con rol *Contributor* en el workspace; ODBC Driver 18 instalado donde corra dbt.
3. `pip install dbt-fabric`, exportar `FABRIC_SQL_ENDPOINT`, `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`.
4. `cd dbt && dbt build --profiles-dir . --target fabric` → crea los esquemas `silver` y `gold` en el Warehouse. Bronze se lee del Lakehouse por nombre a 3 partes (`lh_dechets.dbo.<tabla>`).

## 4b. Orquestación
- **Opción A (recomendada si el cliente ya usa Airflow)**: *Apache Airflow Job* de Fabric → subir `airflow/dags/` y lanzar el DAG con `target=fabric`. La tarea de ingesta dispara el notebook (API REST de Fabric "Run on demand item job" o el provider de Fabric para Airflow).
- **Opción B (todo nativo)**: *Data Pipeline* con actividad Notebook `01_ingest_api` → actividad **dbt job** de Fabric (o notebook que ejecute dbt) → actividad Outlook/Teams en *On fail*. Schedule diario 05:00 "(UTC+01:00) Paris".

## 5. Power BI
1. Warehouse → **New semantic model** → tablas de `gold` y `silver.stg_decheteries` (+ `ops_pipeline_log` del Lakehouse), modo **Direct Lake**.
2. Relaciones (modelo estrella):
   - `kpi_valorisation_annuelle[site_id]` *→ 1* `stg_decheteries[site_id]`
   - `colonnes_geo[commune]` y `colonnes_par_commune[commune]` → dim `commune` (crear tabla con DISTINCT si se requiere filtro cruzado)
3. Pegar medidas de `powerbi/medidas.dax`.
4. Informe con las mismas 3 páginas que Looker Studio (`../gcp/looker_studio/README.md`); mapa con visual **Azure Maps** (latitud/longitud, leyenda = type_dechet).

## 6. Monitoring
- **Monitoring Hub** (barra lateral): historial de ejecuciones de pipeline y notebooks, duración, error.
- **Workspace settings → Monitoring → Workspace monitoring** (crea un Eventhouse con logs del workspace, KQL).
- Tabla **`ops_pipeline_log`**: logs de negocio. Ejemplo SQL endpoint:
```sql
SELECT run_id, MIN(ts) started, MAX(CASE WHEN message='run finished' THEN status END) status,
       SUM(CASE WHEN message='dataset ingested' THEN rows ELSE 0 END) rows_ingested
FROM ops_pipeline_log GROUP BY run_id ORDER BY started DESC;
```
- **Activator**: regla sobre `ops_pipeline_log` (severity = ERROR) → email/Teams.

## 7. Validación
Ejecutar `../validation/checks.sql` en el Warehouse (los nombres de tablas son los mismos gracias a dbt; solo `DOUBLE` → `FLOAT`), exportar a CSV y:
`python ../validation/compare.py bq.csv fabric.csv --tol 0.005`
