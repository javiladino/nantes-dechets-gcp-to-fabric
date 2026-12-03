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
1. Crear **Warehouse** `wh_dechets` en el mismo workspace y copiar su *SQL connection string*.
2. En el equipo donde corre dbt: `pip install dbt-fabric` (usa el conector `mssql-python`, que trae su propio driver ODBC).
3. Autenticación (`FABRIC_AUTH` en `profiles.yml`):
   - **POC / local**: `az login --allow-no-subscriptions` y `FABRIC_AUTH=CLI`. Sin secretos.
   - **CI / producción**: Service Principal (Entra ID) con rol *Contributor* en el workspace, `FABRIC_AUTH=ServicePrincipal` + `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`.
4. Variables en un `.env` local no versionado (`DBT_TARGET=fabric`, `FABRIC_AUTH`, `FABRIC_SQL_ENDPOINT`), luego:
   `set -a; source .env; set +a; cd dbt && dbt build --profiles-dir .` → esquemas `silver` y `gold` en el Warehouse.
   Bronze se lee del Lakehouse por nombre a 3 partes (`lh_dechets.dbo.<tabla>`).

### Problemas encontrados (y su solución)
| Síntoma | Causa | Solución |
|---|---|---|
| `OpenSSL library could not be loaded` (macOS) | El driver ODBC que trae `mssql-python` solo busca OpenSSL en `/opt/homebrew/opt/openssl`, que Homebrew apunta a OpenSSL 4 (no soportado) | `brew install openssl@3` y `ln -sfn ../Cellar/openssl@3/<versión> /opt/homebrew/opt/openssl` (revertir: `brew link --overwrite openssl@4`) |
| `Invalid object name 'lh_dechets.dbo.<tabla>'` justo después del notebook | El **SQL analytics endpoint** del Lakehouse sincroniza los metadatos Delta de forma **asíncrona** (aquí, ~6 min) | Forzar la sincronización antes de dbt: API REST `POST /v1/workspaces/{ws}/sqlEndpoints/{id}/refreshMetadata` (en el Data Pipeline: actividad *Web* o celda final del notebook) |
| `ORDER BY items must appear in the select list…` en `dbt show` | `dbt show` añade `TOP … ORDER BY`, inválido sobre un `UNION` en T-SQL | Envolver la consulta en una subconsulta (`validation/run_checks_fabric.py`) |

## 4a. dbt dentro de Fabric (dbt job)

![dbt job en Fabric](../docs/img/fabric_dbt_job_run.png)
*dbt job `dbt_dechets`: lee la rama dbt-fabric de GitHub, build correcto.*

- El **dbt job** de Fabric importa el proyecto desde GitHub y exige `dbt_project.yml` en la raíz del repo.
  El proyecto vive en `dbt/`, así que se usa la rama espejo **`dbt-fabric`** (solo esa carpeta), regenerada
  por el workflow `.github/workflows/sync-dbt-fabric.yml` en cada push a `main` que toque `dbt/`.
- Autenticación GitHub: *classic personal access token* (requisito del dbt job). Repo público: solo lectura.
- Perfil: lo define el dbt job en su UI (*dbt configurations*: Adapter = Data Warehouse, conexión `wh_dechets`);
  `profiles.yml` del repo solo se usa en local / Airflow.
- Runtime del dbt job: dbt-core 1.11 + dbt-fabric 1.10 (local: 1.12). El proyecto no usa nada específico de 1.12.

## 4b. Orquestación
- **Opción A (recomendada si el cliente ya usa Airflow)**: *Apache Airflow Job* de Fabric → subir `airflow/dags/` y lanzar el DAG con `target=fabric`. La tarea de ingesta dispara el notebook (API REST de Fabric "Run on demand item job" o el provider de Fabric para Airflow).
- **Opción B (todo nativo, implementada)**: *Data Pipeline* `pl_dechets_daily` ([definición](pipelines/pl_dechets_daily.json)) con actividad Notebook `01_ingest_api` → actividad **dbt job** de Fabric (o notebook que ejecute dbt) → actividad Outlook/Teams en *On fail*. Schedule diario 05:00 "(UTC+01:00) Paris".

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
```bash
cd dbt && ../.venv-dbt/bin/python ../validation/run_checks_fabric.py ../data_local/fabric_checks.csv
cd .. && GCP_PROJECT=<id> .venv-dbt/bin/python validation/run_checks_bigquery.py data_local/bq_checks.csv
python3 validation/compare.py data_local/bq_checks.csv data_local/fabric_checks.csv --tol 0.005
```
Resultado del POC (2026-12-01): **0 métricas KO** entre BigQuery y Fabric (7/7 idénticas).

## 5. Data Pipeline `pl_dechets_daily` (implementado)

![Data Pipeline](../docs/img/fabric_data_pipeline.png)
*pl_dechets_daily: ✓ hacia dbt, ✗ hacia una alerta por actividad.*

```
ingest_api (Notebook, 1 reintento) ──✓ Succeeded──▶ dbt_build (dbt job, operación build)
      │✗ Failed                                         │✗ Failed
      ▼                                                 ▼
alerta_ingesta (Office 365 Outlook)              alerta_dbt (Office 365 Outlook)
```
- Parámetro del notebook: `run_date = @formatDateTime(convertFromUtc(pipeline().TriggerTime, 'Romance Standard Time'), 'yyyy-MM-dd')` (equivalente a `{{ ds }}`, pero en hora de París).
- Programación: diaria 05:00 (UTC+01:00) París, con fecha de fin (trial).
- Conexiones (dbt job y Outlook) con OAuth: se crean desde *Conexión → Examinar todo*.
- Trampas: la flecha azul **→** es *On completion* (dbt correría tras un fallo); usar **✓**. Dos ✗ hacia una misma alerta = AND → nunca salta; una alerta por actividad.
- Resultado (2026-12-02): ingesta ~1 min 40 s, dbt ~7 min, `ops_pipeline_log` con el run, reconciliación BigQuery vs Fabric 0 KO.

## 6. Power BI (Direct Lake)

![Modelo semántico](../docs/img/powerbi_semantic_model.png)
*Modelo semántico sm_dechets (Direct Lake sobre gold).*

| Valorisation | Points d'apport | Qualité |
|---|---|---|
| ![](../docs/img/powerbi_1_valorisation.png) | ![](../docs/img/powerbi_2_points_apport.png) | ![](../docs/img/powerbi_3_qualite.png) |

1. Warehouse `wh_dechets` → **Nuevo modelo semántico** `sm_dechets`, modo **Direct Lake en SQL**, tablas de `gold` (incluida `ops_runs_summary`).
   Un modelo Direct Lake lee de **un** elemento: por eso los logs del Lakehouse se resumen en `gold.ops_runs_summary` con dbt.
2. Sin relaciones: las tablas gold ya están agregadas y cada visual usa una sola (como cada gráfico de Looker usa una fuente). En producción: modelo en estrella con dimensiones dbt (`dim_annee`, `dim_site`, `dim_commune`).
3. Medidas: **Vista de consultas DAX** → bloque `DEFINE MEASURE … EVALUATE ROW(...)` con las medidas de `powerbi/medidas.dax` → comprobar los números → enlace *Actualizar modelo: agregar nueva medida* → **Actualizar modelo con cambios**.
   Resultado: 1 534 618,53 t · 0,7809 · 2 757 · 2 069 m · 511 (= BigQuery y Looker).
4. Propiedades: `annee` → *Resumir por: Ninguno*; `lat`/`lon` → *Ninguno* + categoría Latitud/Longitud; formatos (% con 1 decimal, miles).
5. **Nuevo informe** `rpt_dechets`: páginas Valorisation · Points d'apport volontaire · Qualité & observabilité (ver `gcp/looker_studio/README.md`).
   Regla: usar la medida `[Taux de Valorisation]`, nunca la columna `taux_valorisation` (media de ratios = 73,6 %).
