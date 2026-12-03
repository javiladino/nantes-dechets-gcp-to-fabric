# 7. Modern Data Stack: qué se usa, qué no y por qué

## Arquitectura con Airflow + dbt

![DAG de Airflow](img/airflow_dag_graph.png)
*DAG `dechets_nantes_daily`: 7 tareas en verde.*


```mermaid
flowchart LR
    API[(API Nantes Métropole)]
    subgraph AF[Airflow · DAG dechets_nantes_daily · 05:00 Paris]
        T1[ingest_api<br/>Python] --> T2[dbt_test_sources] --> T3[dbt_seed] --> T4[dbt_run] --> T5[dbt_test_models] --> T6[reconcile] --> T7[dbt_docs_generate]
    end
    subgraph DBT[Proyecto dbt único · 3 targets]
        SRC[source bronze] --> STG[staging<br/>stg_*] --> INT[intermediate<br/>int_tonnages_long] --> MRT[marts<br/>gold]
        SEED[seed<br/>ref_decheterie_mapping] --> INT
        MAC[macros cross-db<br/>distance_m · geo_lat · unpivot]
    end
    subgraph TGT[Destinos · --target]
        L[(local<br/>DuckDB)]
        B[(bigquery<br/>GCP · origen)]
        F[(fabric<br/>Warehouse · destino)]
    end
    API --> T1
    T4 -. dbt run .-> DBT
    DBT --> L & B & F
    B --> LS[Looker Studio]
    F --> PBI[Power BI Direct Lake]
```

**Idea central**: el código de transformación (dbt) y la orquestación (DAG de Airflow) **no cambian** al pasar de GCP a Fabric. La migración pasa a ser: cambiar `--target`, adaptar 3 macros de dialecto y mover la ingesta del raw.

## Componente por componente

| Pieza del MDS | ¿Se usa? | Dónde / con qué | Justificación |
|---|---|---|---|
| **Airflow** | Sí | `airflow/` (Docker local, Airflow 3.1). Prod: Cloud Composer (GCP) → *Apache Airflow Job* (Fabric) | Dependencias por éxito, reintentos, backfill (`catchup`, `{{ ds }}`), parámetro de destino, un solo lugar para logs de ejecución |
| **dbt** | Sí | `dbt/`: staging → intermediate → marts, seed, tests, docs | SQL versionado y testeado, linaje automático, **portable** entre BigQuery y Fabric vía adaptadores + macros |
| **SQL** | Sí | Modelos dbt | Es el lenguaje de transformación; las diferencias de dialecto se aíslan en `macros/cross_db.sql` |
| **Python** | Sí | Ingesta API (`gcp/ingestion/main.py`), DAG, validación | Llamadas HTTP, reintentos, logs estructurados: no es trabajo de SQL |
| **Spark / PySpark** | Parcial | Solo en Fabric: notebook `01_ingest_api` (JSON → Delta bronze) | Ver abajo |
| Herramienta de ingesta (Airbyte, Fivetran) | No | Reemplazada por 60 líneas de Python | 1 API REST pública, 3 endpoints, sin autenticación ni paginación compleja |
| Dataproc (Spark en GCP) | No | Reemplazado por BigQuery (vía dbt) | ~3 000 filas; BigQuery es serverless. Un clúster Spark añadiría coste y operación sin beneficio |
| Cloud Scheduler + Scheduled Queries | Eliminados | Reemplazados por Airflow + dbt | Estaban acoplados por **horario**: la transformación corría aunque la ingesta fallara |
| Cloud Composer en el POC | No | Airflow local (Docker) | Composer cuesta ~300-400 $/mes como mínimo; en local el DAG es idéntico |
| dbt Cloud | No | dbt Core + Airflow | El orquestador ya existe; dbt Cloud aportaría IDE/scheduler que no hacen falta |
| Paquetes dbt (dbt_utils) | No | Test genérico propio `dbt_utils_free_unique_combination` | Una dependencia menos (y en Fabric no todas las macros de dbt_utils son compatibles con T-SQL) |

### ¿Por qué Spark sí en Fabric y no en GCP?
- **GCP**: BigQuery lee el NDJSON directamente (external tables) y transforma en SQL. No hace falta ningún motor más.
- **Fabric**: el Warehouse (T-SQL) no lee JSON de `Files/` de forma cómoda. Lo natural es que un notebook PySpark convierta el raw en **tablas Delta bronze** (aplanando `geo_point_2d`), y de ahí en adelante dbt.
- **Cuándo usaría más Spark**: si el volumen fuera de GB/TB, hubiera lógica que SQL no expresa bien (parsing complejo, ML, geoespacial pesado con Sedona) o el cliente trabajara en Lakehouse en vez de Warehouse. En ese caso: `dbt-fabricspark` o notebooks para esos modelos.

### dbt en Fabric: decisión Lakehouse vs Warehouse
| | `dbt-fabric` (Warehouse, T-SQL) | `dbt-fabricspark` (Lakehouse, Spark SQL) |
|---|---|---|
| Madurez | Mantenido por Microsoft, el más usado | Más reciente |
| Motor | T-SQL distribuido | Spark (Livy) |
| Elegido | **Sí** | Alternativa |
| Implicaciones | Sin `BOOLEAN` en SELECT (por eso `est_valorise` es 1/0), sin `QUALIFY`, `ROUND(x, n)` obligatorio, sin STRUCT | Sesiones Spark más lentas de arrancar |

El Warehouse lee las tablas bronze del Lakehouse con nombres a 3 partes (`lh_dechets.dbo.tabla`) sin copiarlas: lo resuelve la `source` de dbt según el target.

## Qué hace portable al proyecto dbt (lo que hay que saber explicar)
1. **Una `source`, tres ubicaciones** (`models/staging/_sources.yml`): ficheros NDJSON en DuckDB, external tables en BigQuery y tablas Delta en Fabric.
2. **Macros con `adapter.dispatch`** (`macros/cross_db.sql`):
   - `distance_m`: `ST_DISTANCE` en BigQuery, Haversine en el resto.
   - `geo_lat/geo_lon`: struct `geo_point_2d.lat` frente a columna aplanada `geo_point_2d_lat`.
   - `unpivot_union`: `UNION ALL` en vez de `UNPIVOT`, que tiene sintaxis distinta en cada motor.
3. **Macros de dbt cross-db**: `dbt.type_float()`, `dbt.type_string()`, `dbt.hash()`, `dbt.concat()`.
4. **SQL de mínimo común denominador**: `ROW_NUMBER` en subconsulta (no `QUALIFY`), flags 1/0 (no boolean), `NULLIF` (no `SAFE_DIVIDE`).
5. **`generate_schema_name`**: los esquemas se llaman `silver`/`gold` en todos los destinos, así que `validation/checks.sql` es el mismo en todas partes.

## Tests de calidad (lo que encontró dbt en datos reales)
| Test | Resultado | Decisión |
|---|---|---|
| `source not_null id_colonne` | **96 nulos** (warn) | No se descartan: son colonnes reales; 84 tienen `id_colonne_ancien` |
| `source unique id_colonne` | **10 id repetidos** (warn) | Algunos son copias exactas, otros colonnes **distintas** con el mismo id → clave técnica `colonne_key` (hash id+tipo+coords) |
| `not_null id_colonne_metier` | 12 sin ningún id (warn) | Se conservan con su clave técnica; reportar a la fuente |
| `relationships site_id` | OK | — |
| `assert_part_tonnes_non_mappees_faible` | OK (< 15 %) | 3 sitios sin match visibles en `dq_tonnages_non_mappes` |
| `assert_taux_valorisation_entre_0_et_1` | OK | — |

> La primera versión del POC deduplicaba por `id_colonne` y **perdía 105 colonnes reales**. Los tests de fuente lo hicieron evidente. Ilustra por qué los tests forman parte del pipeline y no son opcionales.

## Logs con este stack
| Nivel | Dónde |
|---|---|
| Ejecución de tareas (inicio, fin, reintentos, stdout) | Airflow (UI + logs por tarea; en Composer → Cloud Logging, en Fabric → Monitoring del Airflow Job) |
| Logs de negocio de la ingesta (JSON: dataset, rows, status) | stdout de la tarea → Cloud Logging / tabla `ops_pipeline_log` en Fabric |
| Resultados de dbt | `dbt/target/run_results.json` (por modelo y test: estado, duración, filas) → se puede cargar a una tabla de auditoría |
| Fallos | `on_failure_callback` con log JSON estructurado (punto de enganche para Slack, Teams o email) |

## Cómo correrlo
```bash
# dbt solo (sin Airflow)
cd dbt && dbt build --profiles-dir . --target local

# Airflow local (incluye dbt en un virtualenv propio dentro de la imagen)
cd airflow && docker compose up -d --build        # UI: http://localhost:8080
docker compose exec airflow airflow dags test dechets_nantes_daily 2026-11-30

# Linaje / documentación
cd dbt && dbt docs serve --profiles-dir . --port 8081
```

## Preguntas típicas sobre el stack
- **¿Por qué no Cosmos (astronomer-cosmos)?** Cosmos convierte cada modelo dbt en una tarea de Airflow, con reintentos por modelo. Con 9 modelos, `dbt run` y `dbt test` como BashOperator es más simple y legible. Con cientos de modelos usaría Cosmos.
- **¿Por qué `dbt run` + `dbt test` separados y no `dbt build`?** Para ver en Airflow qué fase falló. Además, los tests de fuente corren antes de transformar. `dbt build` intercala ambas fases y también es válido.
- **¿Incremental?** Los datos son una foto completa pequeña, así que se usa `table`. Con volumen grande: `materialized='incremental'` con `unique_key` y filtro `is_incremental()` sobre `ingestion_date`.
- **¿CI/CD?** En cada PR, `dbt build --target local` en DuckDB, sin cloud y en segundos. Después `dbt build --target fabric` en un workspace de test. Por último, Deployment pipelines de Fabric para los items (Lakehouse, notebook, semantic model).
- **¿Secretos?** Variables de entorno: `profiles.yml` usa `env_var()`. En Airflow van en Connections/Variables respaldadas por Secret Manager (GCP) o Key Vault (Azure).
