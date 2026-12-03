# 3. Arquitectura destino — Microsoft Fabric

![Workspace de Fabric](img/fabric_workspace.png)
*Elementos del workspace: notebook, dbt job, Lakehouse (con su SQL endpoint), Data Pipeline, modelo semántico y Warehouse.*

![Notebook y Lakehouse](img/fabric_notebook_lakehouse.png)
*Notebook de ingesta: Files/raw particionado por ingestion_date y tablas bronze Delta.*


```mermaid
flowchart LR
    API[(API Nantes Métropole)]
    GCS[(GCS bucket raw<br/>solo durante migración)]

    subgraph TEN[Tenant Fabric · Entra ID]
        subgraph WS[Workspace ws-dechets-prod · capacidad F SKU]
            PL[Apache Airflow Job<br/>mismo DAG dechets_nantes_daily<br/>05:00]
            NB1[Notebook 01_ingest_api<br/>PySpark: raw + bronze Delta]
            DBT[dbt run/test<br/>target fabric]
            WH[(Warehouse wh_dechets<br/>silver · gold)]
            subgraph LH[Lakehouse lh_dechets · OneLake]
                F[Files/raw/…<br/>NDJSON]
                SC[Shortcut → GCS<br/>histórico]
                T[(Tables Delta bronze<br/>+ ops_pipeline_log)]
                EP[SQL analytics endpoint<br/>T-SQL lectura]
            end
            SM[Semantic model<br/>Direct Lake]
            RPT[Informe Power BI]
            MH[Monitoring Hub]
            WM[(Workspace Monitoring<br/>Eventhouse · KQL)]
            ACT[Activator / Outlook activity<br/>alertas]
        end
        GIT[Git integration<br/>Azure DevOps / GitHub]
    end
    USR([Usuarios negocio])

    PL --> NB1 -->|success| DBT
    API --> NB1 --> F
    GCS -. Shortcut .-> SC
    F & SC --> NB1 --> T
    T -->|lectura 3 partes| DBT --> WH
    T --> EP
    WH --> SM --> RPT --> USR
    PL -. runs .-> MH
    WS -. logs .-> WM
    PL -- Failed --> ACT --> USR
    WS <--> GIT
```

## Qué cambia respecto a GCP
1. **Un solo producto SaaS** (Fabric) reemplaza ~8 servicios GCP. La factura es por **capacidad** (F2, F4… CU/s) no por query/byte escaneado.
2. **Misma orquestación y mismas transformaciones**: el DAG de Airflow y el proyecto dbt son los mismos que en GCP. Cambian el `target` de dbt y la tarea de ingesta. Alternativa 100 % Fabric: Data Pipeline (notebook → dbt).
   **Silver/gold en Warehouse** (dbt-fabric, T-SQL); bronze en Lakehouse (Spark). Power BI Direct Lake funciona sobre ambos.
3. **Almacenamiento único** (OneLake, formato Delta/Parquet abierto). Los mismos ficheros los leen Spark, el SQL endpoint y Power BI (Direct Lake) sin copias.
4. **Logs**: no hay "stdout → Cloud Logging" automático para lógica de negocio. Se combinan:
   - *Monitoring Hub*: estado/duración de cada actividad del pipeline (operacional, ~30 días).
   - *Workspace Monitoring* (Eventhouse, KQL): logs de plataforma del workspace.
   - **Tabla Delta `ops_pipeline_log`** escrita por el propio notebook: logs de negocio (filas, dataset, estado) → equivalente a `ops_logs` de BigQuery y reutilizable en Power BI.
5. **Geoespacial**: Spark SQL en Fabric no tiene `GEOGRAPHY`; se usa lat/lon + Haversine (o librerías como Sedona). Power BI mapea con lat/lon (Azure Maps visual).
6. **Seguridad**: Entra ID + roles de workspace (Admin/Member/Contributor/Viewer) + permisos de item; RLS en el semantic model si se necesita filtrar por pôle/commune.
