# Nantes Déchets — Migrating a data pipeline from GCP to Microsoft Fabric

An end-to-end, **reconciled** migration of a real data pipeline — ingestion, transformations, orchestration, logs and dashboards — from **Google Cloud Platform** (Cloud Storage, BigQuery, Looker Studio) to **Microsoft Fabric** (Lakehouse, Warehouse, Data Pipeline, Power BI Direct Lake).

**Result:** both platforms produce the same numbers — **0 discrepancies on 7 control metrics**, checked at the dbt layer *and* in the Power BI semantic model.

Built with a Modern Data Stack: **Python, SQL, dbt, Airflow, Terraform**, and **Spark** only where it adds value. The data is real open data from **Nantes Métropole** (France): voluntary drop-off waste containers, recycling centres and their tonnages since 2012.

> 🇪🇸 Detailed documentation is in Spanish: [README.es.md](README.es.md) and [docs/](docs/).

## Architecture
![Architecture: GCP → Microsoft Fabric](docs/img/architecture.png)

<details><summary>Mermaid version</summary>

```mermaid
flowchart LR
    API[(Nantes open data API)] --> ING[Python ingestion]
    subgraph GCP[GCP · source]
        GCS[(Cloud Storage<br/>raw JSON)] --> BQ[(BigQuery<br/>bronze → silver → gold)] --> LS[Looker Studio]
        LOG[Cloud Logging] --> BQL[(ops_logs)] --> LS
        AF[Airflow DAG] -.orchestrates.-> ING
    end
    subgraph FAB[Microsoft Fabric · target]
        NB[PySpark notebook] --> OL[(Lakehouse<br/>raw + bronze Delta)] --> WH[(Warehouse<br/>silver · gold)] --> PBI[Power BI Direct Lake]
        PL[Data Pipeline<br/>daily 05:00 Paris] -.orchestrates.-> NB
    end
    ING --> GCS & LOG
    API --> NB
    DBT{{same dbt project}} -- target bigquery --> BQ
    DBT -- target fabric --> WH
```
</details>

| Layer | GCP (source) | Fabric (target) |
|---|---|---|
| Ingestion | Python on Cloud Run Job / Airflow task | PySpark notebook |
| Raw / bronze | GCS (Hive-partitioned NDJSON) + BigQuery external tables | Lakehouse files + Delta tables |
| Transformations | dbt → BigQuery | **same dbt project** → Fabric Warehouse (`dbt-fabric`), run by a native Fabric dbt job |
| Orchestration | Airflow (Docker) | Fabric Data Pipeline (success/failure branches, e-mail alerts, schedule) |
| Observability | Cloud Logging sink → BigQuery views | Delta log table → `gold.ops_runs_summary` |
| BI | Looker Studio | Power BI, Direct Lake semantic model + DAX measures |
| Infrastructure | Terraform | Fabric workspace items (pipeline definition versioned in `fabric/pipelines/`) |

## Key design decisions
- **Change as little as possible.** One dbt project, three targets (`local` DuckDB, `bigquery`, `fabric`). SQL dialect differences are isolated in [`dbt/macros/cross_db.sql`](dbt/macros/cross_db.sql) (geo distance, lat/lon extraction, unpivot).
- **Fabric ingests from the source API, not from GCP.** GCP is only needed once, for historical data (OneLake shortcut or copy), so it can be decommissioned.
- **Spark only where it pays off.** It is used to convert JSON into Delta in Fabric. With ~3,000 rows, transformations stay in SQL.
- **Data quality as code.** dbt tests use `warn` for known source issues (null and duplicate ids) and `error` for business rules (the recovery rate must be in [0, 1]).
- **Reconciliation as the migration acceptance test.** Portable SQL checks ([`validation/checks.sql`](validation/checks.sql)) run on each platform and are compared with a tolerance ([`validation/compare.py`](validation/compare.py)).

## Results
| Metric | Value (BigQuery = Fabric = Power BI) |
|---|---|
| Waste containers (after cleaning) | 2,757 |
| Recycling centres | 15 |
| Tonnage rows (2012–2024) | 203 |
| Total tonnage | 1,534,618.53 t |
| Recovery rate | **78.1 %** |
| Mean distance to nearest recycling centre | 2,069 m |
| Containers more than 3 km away | 511 |

![Reconciliation BigQuery vs Fabric: 0 KO](docs/img/reconciliation_0_ko.png)

`dbt build`: 27 PASS · 3 WARN (known source quality issues) · 0 ERROR on every target.

## Screenshots
### GCP (source)
| BigQuery: medallion datasets | Cloud Run Job: ingestion runs |
|---|---|
| ![BigQuery datasets bronze, silver, gold, ops_logs](docs/img/gcp_bigquery_datasets.png) | ![Cloud Run Job executions](docs/img/gcp_cloud_run_job.png) |

**Airflow**: the 7-task DAG (ingest → dbt test sources → seed → run → test → reconcile → docs), all green.

![Airflow DAG dechets_nantes_daily](docs/img/airflow_dag_graph.png)

### Microsoft Fabric (target)
| Workspace: every item of the solution | Ingestion notebook + Lakehouse (raw files partitioned by `ingestion_date`, bronze Delta tables) |
|---|---|
| ![Fabric workspace items](docs/img/fabric_workspace.png) | ![Fabric notebook and Lakehouse](docs/img/fabric_notebook_lakehouse.png) |

| Data Pipeline: notebook → dbt job on success, one e-mail alert per activity on failure | Native dbt job: the same dbt project, read from GitHub, scheduled build |
|---|---|
| ![Fabric Data Pipeline](docs/img/fabric_data_pipeline.png) | ![Fabric dbt job run](docs/img/fabric_dbt_job_run.png) |

**Power BI semantic model** (Direct Lake on the `gold` schema of the Warehouse):

![Power BI semantic model](docs/img/powerbi_semantic_model.png)

### Dashboards: the same three pages on both platforms
| | Looker Studio (GCP) | Power BI Direct Lake (Fabric) |
|---|---|---|
| Valorisation | ![Looker Studio – Valorisation](docs/img/looker_1_valorisation.png) | ![Power BI – Valorisation](docs/img/powerbi_1_valorisation.png) |
| Points d'apport volontaire | ![Looker Studio – Points d'apport volontaire](docs/img/looker_2_points_apport.png) | ![Power BI – Points d'apport volontaire](docs/img/powerbi_2_points_apport.png) |
| Qualité & observabilité | ![Looker Studio – Qualité & observabilité](docs/img/looker_3_qualite.png) | ![Power BI – Qualité & observabilité](docs/img/powerbi_3_qualite.png) |

## Lessons learned
1. **Average of ratios vs ratio of sums.** A dashboard showed a 73.6 % recovery rate instead of 78.1 %. The BI tool averaged a per-site ratio, which gives a small site the same weight as a large one. Reconciliation caught it. The fix is `SUM(recovered) / SUM(total)`, implemented as a DAX measure.
2. **Unreliable source ids.** The container id has nulls and duplicates, sometimes on physically different containers. Deduplicating on it silently dropped 105 real containers. A technical key (a hash of id, type and coordinates) keeps them, and only exact copies are removed.
3. **Fabric's SQL analytics endpoint syncs asynchronously.** Right after Spark writes Delta, dbt failed with `Invalid object name`. The notebook now forces a metadata refresh through the REST API before handing over to dbt.
4. **Pipeline dependency semantics.** An *on completion* arrow runs downstream even after a failure. Two *on failure* arrows into a single alert are AND-ed, so the alert never fires. Use one alert per activity.

## Repository layout
```
airflow/         Airflow DAG (ingest → dbt test sources → seed → run → test → reconcile → docs) + Docker
dbt/             dbt project: staging / intermediate (silver), marts (gold), seeds, tests, cross-db macros
gcp/             ingestion (Cloud Run Job), BigQuery SQL, Terraform, Looker Studio guide
fabric/          PySpark ingestion notebook, Data Pipeline definition, DAX measures, setup guide
validation/      Python reference implementation, portable SQL checks, source/target comparator
docs/            architecture, data flow, service mapping, migration plan, FAQ, stack rationale (Spanish)
```

## Run it locally (no cloud needed)
```bash
# Full pipeline in Airflow (ingestion → dbt → reconciliation)  ->  http://localhost:8080
cd airflow && docker compose up -d --build
docker compose exec airflow airflow dags test dechets_nantes_daily 2026-11-30

# or dbt alone on DuckDB
uv venv -p 3.12 .venv-dbt && VIRTUAL_ENV=.venv-dbt uv pip install dbt-core dbt-duckdb requests
(cd gcp/ingestion && ../../.venv-dbt/bin/python main.py --local ../../data_local)
cd dbt && ../.venv-dbt/bin/dbt build --profiles-dir . --target local
```
For cloud deployment, see [`gcp/deploy.sh`](gcp/deploy.sh) + [`gcp/terraform/`](gcp/terraform/) and [`fabric/README.md`](fabric/README.md).

## Data source and licence
- Data: **© Nantes Métropole**, published on [data.nantesmetropole.fr](https://data.nantesmetropole.fr) under the [Licence Ouverte / Open Licence (Etalab)](https://www.etalab.gouv.fr/licence-ouverte-open-licence). Extracted with the Opendatasoft Explore API v2.1 in November–December 2026. Datasets:
  - [Localisation des colonnes d'apport volontaire](https://data.nantesmetropole.fr/explore/dataset/244400404_localisation-des-colonnes-apports-volontaires-de-nantes-metropole/)
  - [Déchèteries / écopoints](https://data.nantesmetropole.fr/explore/dataset/244400404_decheteries-ecopoints-nantes-metropole/)
  - [Tonnages des déchèteries](https://data.nantesmetropole.fr/explore/dataset/244400404_decheteries-ecopoints-nantes-metropole-tonnages/)
- The derived figures and the "recovered" definition (every stream except general waste and asbestos) are this project's own assumptions, not official Nantes Métropole statistics.
- Code: [MIT](LICENSE).
