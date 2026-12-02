# CLAUDE.md

Proyecto de portafolio: pipeline de datos de residuos de Nantes Métropole (datos abiertos) en GCP y su migración a Microsoft Fabric, con un Modern Data Stack (Airflow, dbt, Python, SQL, Spark donde aporta).

## Convenciones
- Documentación y comentarios en **español**; nombres de datos en francés (vienen de la fuente). Excepción: `README.md` en **inglés** (cara pública); `README.es.md` es la versión española detallada.
- Proyecto público: **no mencionar empresas ni clientes reales**, ni datos personales. Nombre del pipeline en logs: `nantes-dechets`.
- Diagramas en Mermaid dentro de los `.md` de `docs/`.
- Al cambiar una regla de negocio o un número de referencia, actualizar `README.md`, `README.es.md`, `docs/02_flujo_datos_gcp.md` y `docs/07_modern_data_stack.md`.

## Comandos
```bash
# Entorno (Python 3.12 vía uv; dbt-core 1.12 + dbt-duckdb)
uv venv -p 3.12 .venv-dbt && VIRTUAL_ENV=.venv-dbt uv pip install dbt-core dbt-duckdb requests

# Ingesta local (API -> data_local/raw/<dataset>/ingestion_date=YYYY-MM-DD/*.ndjson)
(cd gcp/ingestion && ../../.venv-dbt/bin/python main.py --local ../../data_local)

# dbt (ejecutar SIEMPRE desde dbt/: la source DuckDB usa la ruta relativa ../data_local/raw)
cd dbt && ../.venv-dbt/bin/dbt build --profiles-dir . --target local

# Reconciliación (referencia Python vs salida dbt)
python3 validation/reference_local.py data_local/raw
cd dbt && ../.venv-dbt/bin/python ../validation/run_checks_duckdb.py ../data_local/dechets.duckdb ../data_local/duckdb_checks.csv
python3 validation/compare.py validation/expected_summary.csv data_local/duckdb_checks.csv

# Airflow local (3.1.3, standalone, sin login) -> http://localhost:8080
cd airflow && docker compose up -d --build
docker compose exec airflow airflow dags test dechets_nantes_daily 2026-11-30
docker compose down
# Airflow local contra GCP (credenciales ADC montadas en solo lectura)
GCP_PROJECT=<id> docker compose -f docker-compose.yml -f docker-compose.gcp.yml up -d --build

# Terraform (GCP)
cd gcp/terraform && terraform init -backend=false && terraform validate
```

## Arquitectura (resumen)
- **Ingesta**: `gcp/ingestion/main.py` (Python, logs JSON estructurados en stdout). Es el mismo script para el Cloud Run Job, para la tarea de Airflow y para el modo local.
- **Orquestación**: Airflow, DAG `airflow/dags/dechets_nantes_daily.py`: ingest → dbt test sources → seed → run → test models → reconcile → docs. Parámetro `target` (local | bigquery | fabric). dbt va en un venv propio dentro de la imagen (`/opt/dbt-venv`).
- **dbt**: un proyecto, 3 targets (`dbt/profiles.yml`): `local` = DuckDB, `bigquery` = origen, `fabric` = Warehouse (dbt-fabric).
  - Capas: staging (vistas, esquema `silver`), intermediate (`silver`), marts (`gold`). `generate_schema_name` fuerza nombres exactos `silver`/`gold`.
  - Diferencias de dialecto en `dbt/macros/cross_db.sql`: `distance_m`, `geo_lat`/`geo_lon`, `unpivot_union`. SQL de mínimo común denominador: sin QUALIFY, flags 1/0 en vez de boolean, `ROUND(x, 0)`.
- **GCP**: GCS raw → BigQuery bronze (external tables, `gcp/sql/01_*`) → dbt. Log sink → dataset `ops_logs` → vistas `gcp/sql/04_*`. Ya no se usan Cloud Scheduler ni Scheduled Queries: los reemplazan Airflow y dbt.
- **Fabric**: notebook `fabric/notebooks/01_ingest_api.py` (PySpark) escribe raw, bronze Delta (lat/lon aplanados como `geo_point_2d_lat/_lon`) y `ops_pipeline_log`. dbt construye silver/gold en el Warehouse. Power BI con Direct Lake (`fabric/powerbi/medidas.dax`).

## Decisiones y su porqué (ver docs/07)
- Sin Spark en GCP: unas 3 000 filas, BigQuery basta. Spark solo en Fabric, para convertir JSON en Delta bronze.
- Sin Airbyte/Fivetran (una API simple), sin Composer en el POC (coste), sin dbt Cloud, sin dbt_utils (test genérico propio), sin Cosmos (pocos modelos).
- `dbt-fabric` (Warehouse) antes que `dbt-fabricspark`, por madurez.

## Datos y reglas de negocio
- Fuente: API Opendatasoft v2.1 `data.nantesmetropole.fr`, endpoint `/exports/json`. Datasets en `DATASETS` de `main.py`.
- Colonnes: 96 `id_colonne` nulos y 10 id repetidos, algunos en colonnes distintas. Clave técnica `colonne_key` = hash(id, id_ancien, tipo, lat, lon); solo se eliminan copias exactas. **No deduplicar por `id_colonne`**: perdía 105 colonnes.
- Los nombres de déchèteries difieren entre tonnages y el referencial: seed `dbt/seeds/ref_decheterie_mapping.csv`. 3 sitios sin match (Nantes, Mauves sur Loire, Viarme) → `gold.dq_tonnages_non_mappes`.
- Valorizado = todo flujo salvo `tout_venant` y `amiante` (var `flux_non_valorises`; supuesto).
- `taux = SUM(valorisé) / SUM(total)`, nunca una media de ratios.
- Umbral de 3 km: se compara la distancia **ya redondeada**, igual en gold y en la referencia Python.

## Números de referencia (2026-11-30)
2 757 colonnes · 15 déchèteries · 203 filas de tonnages · 1 534 618.53 t · taux 0.7809 · distancia media 2 069 m · 511 colonnes a > 3 km. `dbt build --target local`: 27 PASS, 3 WARN (calidad conocida), 0 ERROR.

## Estado
- Probado: ingesta local, dbt target local, DAG completo en Airflow (7/7 tareas OK), reconciliación (0 KO), `terraform validate`, `dbt parse --target bigquery`.
- Desplegado en GCP (2026-11-30): Terraform apply, Cloud Build, Cloud Run Job, bronze, `dbt build --target bigquery` (27 PASS, 3 WARN, 0 ERROR), reconciliación BigQuery 0 KO; DAG en Airflow local con target=bigquery 7/7 OK (`validation/run_checks_bigquery.py`).
- Fabric (2026-12-01): notebook de ingesta → bronze Delta, `dbt build --target fabric` (27 PASS, 3 WARN, 0 ERROR), reconciliación BigQuery vs Fabric 0 KO (`validation/run_checks_fabric.py`). Looker Studio validado.
- Fabric (2026-12-02): Data Pipeline `pl_dechets_daily` (notebook → dbt job `dbt_dechets` build, alertas Outlook en fallo, diario 05:00 París) ejecutado OK; reconciliación 0 KO. Definición en `fabric/pipelines/pl_dechets_daily.json` (IDs y correo anonimizados).
- `gold.ops_runs_summary` (solo target fabric): resumen de `lh_dechets.dbo.ops_pipeline_log` en el Warehouse, porque un modelo Direct Lake solo lee de un elemento. Por eso en Fabric dbt build da un modelo más que en local/BigQuery.
- Power BI (2026-12-02): modelo semántico `sm_dechets` (Direct Lake sobre SQL, 6 tablas gold sin relaciones: cada visual usa una tabla), 12 medidas de `medidas.dax` verificadas con una consulta DAX (mismos 7 números), informe `rpt_dechets` con las 3 páginas de Looker.
- **Pendiente**: nada obligatorio. Opcional: Shortcut GCS, prueba de alerta por fallo forzado, estado de Terraform en GCS.
- Fabric: tras escribir Delta, el SQL endpoint tarda en sincronizar; forzar `refreshMetadata` antes de dbt.
- Airflow: `{{ ds }}` es la fecha lógica en UTC; un run del día D a las 05:00 de París procesa D-1.
- Publicado en GitHub (`main`; la rama `dbt-fabric` = subtree de `dbt/`, sincronizada por GitHub Actions, la lee el dbt job de Fabric). El estado de Terraform es local (no versionado).
