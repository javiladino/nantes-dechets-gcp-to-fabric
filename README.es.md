# Nantes Déchets — Pipeline de datos de residuos y migración GCP → Microsoft Fabric

> 🇬🇧 English version: [README.md](README.md)

Migración completa y **reconciliada** (0 diferencias en 7 métricas de control) de un pipeline de datos, sus logs y sus dashboards desde **Google Cloud Platform (BigQuery + Looker Studio)** hacia **Microsoft Fabric (Lakehouse/Warehouse + Power BI)**. Usa un **Modern Data Stack**: Airflow, dbt, Python, SQL y Spark donde aporta. Los datos son abiertos y reales, de **Nantes Métropole**:

| Dataset | Filas | Uso |
|---|---|---|
| Localisation des colonnes d'apport volontaire | 2 762 → 2 757 tras limpieza | mapa, densidad, distancia a déchèterie |
| Déchèteries / écopoints | 15 | sitios (lat/lon) |
| Tonnages des déchèteries (2012‑2024) | 203 | tasa de valorización por flujo y año |

### Origen de los datos (ingesta)
Portal de datos abiertos de Nantes Métropole (plataforma Opendatasoft), **API Explore v2.1**, pública y sin autenticación. El prefijo `244400404` es el SIREN de Nantes Métropole. La ingesta (`gcp/ingestion/main.py`, `fabric/notebooks/01_ingest_api.py`) usa el endpoint **`/exports/json`**, que devuelve el dataset completo en una sola llamada (`/records` está paginado a 100 filas).

Patrón: `https://data.nantesmetropole.fr/api/explore/v2.1/catalog/datasets/{dataset_id}/exports/json`

| Nombre lógico (raw) | Ficha del dataset | Endpoint de ingesta |
|---|---|---|
| `colonnes_apport_volontaire` | [portal](https://data.nantesmetropole.fr/explore/dataset/244400404_localisation-des-colonnes-apports-volontaires-de-nantes-metropole/) | [exports/json](https://data.nantesmetropole.fr/api/explore/v2.1/catalog/datasets/244400404_localisation-des-colonnes-apports-volontaires-de-nantes-metropole/exports/json) |
| `decheteries_ecopoints` | [portal](https://data.nantesmetropole.fr/explore/dataset/244400404_decheteries-ecopoints-nantes-metropole/) | [exports/json](https://data.nantesmetropole.fr/api/explore/v2.1/catalog/datasets/244400404_decheteries-ecopoints-nantes-metropole/exports/json) |
| `tonnages_decheteries` | [portal](https://data.nantesmetropole.fr/explore/dataset/244400404_decheteries-ecopoints-nantes-metropole-tonnages/) | [exports/json](https://data.nantesmetropole.fr/api/explore/v2.1/catalog/datasets/244400404_decheteries-ecopoints-nantes-metropole-tonnages/exports/json) |

Cada ejecución escribe `raw/<nombre_lógico>/ingestion_date=YYYY-MM-DD/<nombre_lógico>.ndjson` (partición Hive, idempotente: re-ejecutar el mismo día sobrescribe el mismo fichero).

### Dashboards
- **Looker Studio (GCP)**: [informe Nantes Déchets](https://datastudio.google.com/reporting/2d0c5f7f-8695-42e2-a655-809ed2353b86) — sobre `gold` y `ops_logs` en BigQuery; guía de construcción en [gcp/looker_studio/README.md](gcp/looker_studio/README.md).
- **Power BI (Fabric)**: informe `rpt_dechets` sobre el modelo semántico `sm_dechets` (Direct Lake sobre SQL del Warehouse, esquema `gold`), mismas 3 páginas que Looker; medidas en [fabric/powerbi/medidas.dax](fabric/powerbi/medidas.dax), guía en [fabric/README.md](fabric/README.md#6-power-bi-direct-lake).

## Arquitectura en una imagen
```mermaid
flowchart LR
    API[(API Nantes)] --> ING[Python ingesta]
    subgraph AF[Airflow DAG · mismo en GCP y Fabric]
        ING --> DBT[dbt seed · run · test]
    end
    subgraph GCP[GCP · origen]
        GCS[(GCS raw)] --> BQ[(BigQuery<br/>bronze→silver→gold)] --> LS[Looker Studio]
        LOG[Cloud Logging] --> BQL[(ops_logs)] --> LS
    end
    subgraph FAB[Fabric · destino]
        OL[(Lakehouse<br/>raw + bronze Delta)] --> WH[(Warehouse<br/>silver · gold)] --> PBI[Power BI Direct Lake]
        OPS[(ops_pipeline_log)] --> PBI
    end
    ING --> GCS & LOG
    ING -.notebook PySpark.-> OL
    DBT -- target bigquery --> BQ
    DBT -- target fabric --> WH
    GCS -. Shortcut .-> OL
```

## Estructura
```
airflow/                         DAG dechets_nantes_daily + Docker (Airflow 3.1, dbt en venv propio)
dbt/                             proyecto dbt: 3 targets (local DuckDB · bigquery · fabric)
  models/staging|intermediate|marts, seeds/, macros/cross_db.sql, tests/
gcp/ingestion/                   ingesta Python (Cloud Run Job / tarea Airflow), logs JSON
gcp/sql/                         external tables bronze + vistas de logs (lo único fuera de dbt)
gcp/terraform/                   infra GCP (bucket, BQ, SA, Cloud Run Job, log sink, alerta)
gcp/looker_studio/README.md      construcción del dashboard
fabric/notebooks/01_ingest_api.py  PySpark: API → raw → bronze Delta + logs
fabric/powerbi/medidas.dax       medidas DAX (equivalentes de campos calculados Looker)
fabric/README.md                 puesta en marcha en Fabric (Lakehouse, Warehouse, dbt, Airflow Job)
validation/                      referencia Python, checks SQL portables, comparador origen/destino
docs/01..07                      arquitectura, flujo, mapeo, plan de migración, Q&A, Modern Data Stack
```

## Cómo reproducirlo
1. **Pipeline completo en local, sin cloud (10 min)**
   ```bash
   cd airflow && docker compose up -d --build            # http://localhost:8080
   docker compose exec airflow airflow dags test dechets_nantes_daily 2026-11-30
   ```
   Ejecuta ingesta → tests de fuente → seed → modelos → tests → reconciliación → docs. Mira los logs de cada tarea en la UI.
   Sin Docker: `cd dbt && dbt build --profiles-dir . --target local` (con `pip install dbt-duckdb`).
2. **Leer** docs/07 (stack y justificaciones), docs/01 → 02 (origen) y docs/03 → 04 → 05 (destino y migración).
3. **GCP** (free trial): `PROJECT_ID=<tu-proyecto> gcp/deploy.sh`, luego el DAG con `target=bigquery`; dashboard Looker (gcp/looker_studio).
   Prueba a forzar un error (por ejemplo, un dataset_id erróneo) y observa los reintentos, el log ERROR y que dbt no se ejecuta.
4. **Fabric** (trial 60 días): `fabric/README.md` → `dbt build --target fabric`, informe Power BI.
5. **Reconciliar**: `validation/checks.sql` en ambos lados → `validation/compare.py`.
6. FAQ técnico: docs/06.
7. Limpieza: `docker compose down` · `terraform -chdir=gcp/terraform destroy -var project_id=<tu-proyecto>`.

## Números de referencia (2026‑11‑30, reconciliados Python ↔ dbt)
2 757 colonnes · 15 déchèteries · 1 534 618 t (2012‑2024) · **tasa de valorización 78,1 %** · distancia media a déchèterie 2 069 m · 511 colonnes a > 3 km.

## Calidad de datos detectada por los tests dbt
- 96 `id_colonne` nulos y 10 id repetidos (algunos son colonnes distintas) → clave técnica `colonne_key`.
- Nombres de déchèteries distintos entre datasets → seed `ref_decheterie_mapping`. 3 sitios sin equivalente quedan visibles en `gold.dq_tonnages_non_mappes`.

## Supuestos
- Valorizado = todo flujo salvo `tout_venant` y `amiante` (var dbt `flux_non_valorises`, a validar con negocio).
- Los 3 targets de dbt (`local`, `bigquery`, `fabric`) se han ejecutado contra cuentas reales; las salidas están reconciliadas (0 KO) en dbt, en Looker Studio y en el modelo semántico de Power BI.

## Datos y licencia
- Datos: **© Nantes Métropole**, [data.nantesmetropole.fr](https://data.nantesmetropole.fr), bajo [Licence Ouverte / Open Licence (Etalab)](https://www.etalab.gouv.fr/licence-ouverte-open-licence); extraídos con la API Explore v2.1 (noviembre–diciembre de 2026). Las cifras derivadas y la definición de "valorizado" son supuestos de este proyecto, no estadísticas oficiales.
- Código: [MIT](LICENSE).
