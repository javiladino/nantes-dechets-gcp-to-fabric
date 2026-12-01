# 4. Mapeo de servicios y artefactos GCP → Fabric

## Servicios
| GCP | Fabric | Notas de migración |
|---|---|---|
| Cloud Storage (bucket raw) | OneLake · Lakehouse `Files/` | **Shortcut a GCS** (lectura sin copia, compatible S3/GCS) para el histórico; o Copy activity |
| BigQuery dataset | Lakehouse (tablas Delta) o **Warehouse** (T-SQL, transacciones) | Lakehouse si el equipo es Spark/Python; Warehouse si es SQL puro |
| BigQuery external table | Shortcut + tabla Delta / `spark.read` | — |
| Scheduled Query (DTS) | Notebook Spark SQL, o Stored procedure en Warehouse, o Dataflow Gen2 | Reescritura de dialecto |
| **dbt** (`dbt-bigquery`) | **dbt** (`dbt-fabric` Warehouse / `dbt-fabricspark` Lakehouse) | Mismo proyecto, otro `--target`; macros para el dialecto (docs/07) |
| **Airflow** (Cloud Composer) | **Apache Airflow Job** de Fabric (o Data Pipeline) | Mismo DAG |
| Cloud Run Job (Python) | Notebook PySpark / Python notebook | `google-cloud-storage` → `notebookutils.fs` |
| Cloud Scheduler | Schedule del Data Pipeline | Zona horaria: "Romance Standard Time" = París |
| Cloud Functions/Workflows | Data Pipeline (activities, dependencias, bucles ForEach) | — |
| Cloud Logging | Monitoring Hub + Workspace Monitoring (KQL) + tabla de logs propia | Ver docs/05 §Logs |
| Log Router sink → BQ | `saveAsTable("ops_pipeline_log")` / Eventhouse | — |
| Cloud Monitoring alert | Activator (Reflex) o activity Outlook/Teams en rama `Failed` | — |
| Looker Studio | Power BI (semantic model + report) | **Rehacer**, no hay conversión automática |
| IAM / Service Account | Entra ID, Service Principal / Workspace Identity, roles workspace | — |
| Secret Manager | Azure Key Vault (referenciado desde conexiones) | — |
| Terraform `google` | Git integration + Deployment pipelines (Dev→Test→Prod); provider Terraform `fabric` | — |
| Artifact Registry/Cloud Build | Entornos (Environment) de Spark con librerías | — |

## Dialecto SQL — chuleta BigQuery → Spark SQL / T-SQL
| BigQuery | Spark SQL (Lakehouse) | T-SQL (Warehouse) |
|---|---|---|
| `` `proj.ds.tabla` `` | `tabla` / `lakehouse.tabla` | `[schema].[tabla]` |
| `SAFE_CAST(x AS INT64)` | `try_cast(x AS INT)` | `TRY_CAST(x AS INT)` |
| `SAFE_DIVIDE(a,b)` | `a / NULLIF(b,0)` (o `try_divide`) | `a / NULLIF(b,0)` |
| `IF(c,a,b)` / `COUNTIF(c)` | `IF(c,a,b)` / `COUNT_IF(c)` | `IIF(c,a,b)` / `SUM(CASE…)` |
| `QUALIFY ROW_NUMBER()…=1` | subquery + `WHERE rn=1` (Spark ≥3.4 no; Databricks sí) | subquery |
| `UNPIVOT` | `stack()` / `UNPIVOT` (Spark ≥3.4) | `UNPIVOT` |
| `ARRAY_AGG(STRUCT…)[OFFSET(0)]` | `max_by` / `ROW_NUMBER` | `ROW_NUMBER` |
| `GEOGRAPHY`, `ST_DISTANCE`, `ST_DWITHIN` | lat/lon + Haversine UDF | `geography` no soportado en Warehouse Fabric → Haversine |
| `PARTITION BY date` / `CLUSTER BY` | `partitionBy` / `OPTIMIZE … ZORDER BY`, V-Order | automático |
| `CREATE OR REPLACE TABLE … AS` | igual (Delta) | `CREATE TABLE AS SELECT` (CTAS) + `DROP` |
| `STRUCT` / `jsonPayload.campo` | `col.campo` | `JSON_VALUE` |

## Dashboard — Looker Studio → Power BI
| Looker Studio | Power BI |
|---|---|
| Fuente de datos (conector BigQuery) | Semantic model (Direct Lake sobre Delta) |
| Campo calculado | Medida DAX (`fabric/powerbi/medidas.dax`) o columna calculada |
| Control de período / filtro | Slicer / filtro de página |
| Google Maps / mapa burbujas | Azure Maps visual (lat/lon) |
| Blending de fuentes | Relaciones en el modelo (estrella) |
| Credenciales propietario/visor | Identidad fija (SSO off) / SSO Entra ID + RLS |
| Programación email | Suscripciones Power BI |
| Caché de datos (freshness) | Direct Lake: *framing* automático tras cada carga Delta |
