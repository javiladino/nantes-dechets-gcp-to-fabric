# 1. Arquitectura de infraestructura — GCP (sistema origen)

> Versión actual: orquestación con **Airflow** y transformaciones con **dbt** (ver [07_modern_data_stack.md](07_modern_data_stack.md)). Cloud Scheduler y Scheduled Query se muestran como el diseño "antes" que se reemplazó, porque es un patrón muy común en clientes GCP.

```mermaid
flowchart LR
    subgraph EXT[Exterior]
        API[(API Opendatasoft<br/>data.nantesmetropole.fr)]
        USR([Usuarios negocio])
    end

    subgraph GCP[Proyecto GCP · europe-west9 Paris]
        SCH[Airflow DAG<br/>Composer en prod · local en POC<br/>antes: Cloud Scheduler]
        AR[(Artifact Registry<br/>imagen ingestion)]
        CRJ[Cloud Run Job<br/>dechets-ingestion<br/>Python]
        GCS[(Cloud Storage<br/>bucket *-dechets-raw<br/>raw/…/ingestion_date=)]
        subgraph BQ[BigQuery]
            B[(bronze<br/>external tables)]
            S[(silver)]
            G[(gold)]
            L[(ops_logs)]
        end
        DTS[dbt run/test<br/>target bigquery<br/>antes: Scheduled Query]
        LOG[Cloud Logging<br/>Logs Explorer]
        SINK[Log Router sink]
        MON[Cloud Monitoring<br/>log-based metric + alert]
        SA{{Service Account<br/>sa-dechets-pipeline}}
    end

    LS[Looker Studio<br/>dashboard]

    SCH -- "run job (SA)" --> CRJ
    SCH -- "después de ingest OK" --> DTS
    AR -- imagen --> CRJ
    API -- "HTTPS GET /exports/json" --> CRJ
    CRJ -- "NDJSON" --> GCS
    CRJ -- "stdout JSON" --> LOG
    GCS -. "lectura (external table)" .-> B
    DTS -- "SQL" --> S --> G
    B --> DTS
    LOG --> SINK --> L
    LOG --> MON -- email --> USR
    G --> LS
    L --> LS
    LS --> USR
    SA -.identidad.- CRJ & DTS & SCH
```

## Componentes y por qué existen

![Datasets de BigQuery](img/gcp_bigquery_datasets.png)
*Datasets bronze (external tables), silver, gold y ops_logs en BigQuery.*

![Cloud Run Job](img/gcp_cloud_run_job.png)
*Cloud Run Job `dechets-ingestion`: ejecuciones correctas.*


| Servicio | Rol en el pipeline | Depende de | Si falla… |
|---|---|---|---|
| **Airflow** (antes Cloud Scheduler) | Dispara la ingesta y después dbt | SA con `run.invoker` + `bigquery.jobUser` | Reintentos; si la ingesta falla, dbt **no** corre (antes: corría igual sobre datos viejos) |
| **Artifact Registry** | Guarda la imagen Docker del job | Cloud Build | El job no arranca (`ImagePullError`) |
| **Cloud Run Job** | Ejecuta `main.py`: API → GCS + logs | Imagen, SA, API externa | Exit 1 → ejecución *Failed* → log ERROR → alerta |
| **Cloud Storage** | Data lake RAW (inmutable, particionado por fecha) | — | Fuente de verdad: permite reprocesar |
| **BigQuery bronze** | *External tables* sobre GCS (no copia datos) | GCS | Lee lo que haya en el bucket |
| **dbt** (antes Scheduled Query) | Seed + modelos silver/gold + tests | bronze, SA `bigquery.jobUser` + `dataEditor` | La tarea falla en Airflow; gold conserva la última versión buena |
| **Cloud Logging** | Recibe stdout del job; JSON → `jsonPayload` | — | — |
| **Log Router sink** | Copia los logs del job a BigQuery `ops_logs` | Writer identity con `dataEditor` | Dashboard de observabilidad vacío |
| **Cloud Monitoring** | Métrica basada en logs (ERROR) + alert policy | Logging | No se notifica el fallo |
| **Looker Studio** | Dashboard (fuera del proyecto GCP, conector BigQuery) | gold, ops_logs, credenciales del propietario/visor | — |

## IAM (mínimo privilegio)
- `sa-dechets-pipeline`: `storage.objectAdmin` **solo en el bucket**, `bigquery.dataEditor` **solo en bronze/silver/gold**, `bigquery.jobUser` y `run.invoker` a nivel proyecto.
- El sink tiene su propia identidad (`writer_identity`) con `dataEditor` en `ops_logs`.
- Looker Studio: credenciales del *propietario* (el informe consulta con la cuenta del creador) o del *visor* (cada usuario necesita acceso a BigQuery). **Pregunta clave en la migración**: ¿qué modo usan hoy? Determina el modelo de seguridad en Power BI.
