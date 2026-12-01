# 2. Flujo de datos (data flow + lineage) — GCP

```mermaid
flowchart TD
    subgraph SRC[Fuente · API Nantes Métropole]
        A1[colonnes apport volontaire<br/>2 762 filas · lat/lon]
        A2[déchèteries / écopoints<br/>15 filas · lat/lon]
        A3[tonnages déchèteries<br/>203 filas · formato ANCHO<br/>1 fila = sitio×año, 20 columnas de flujo]
    end

    subgraph RAW[GCS raw · NDJSON · partición ingestion_date]
        R1[raw/colonnes_apport_volontaire/]
        R2[raw/decheteries_ecopoints/]
        R3[raw/tonnages_decheteries/]
    end

    subgraph BRZ[BigQuery bronze · external tables]
        B1[bronze.colonnes_apport_volontaire]
        B2[bronze.decheteries_ecopoints]
        B3[bronze.tonnages_decheteries]
    end

    subgraph SLV[BigQuery silver · modelos dbt]
        S1[stg_colonnes<br/>clave técnica colonne_key]
        S2[stg_decheteries]
        S3[int_tonnages_long<br/>ancho → LARGO<br/>+ est_valorise 1/0]
        M[seed ref_decheterie_mapping]
    end

    subgraph GLD[BigQuery gold]
        G1[kpi_valorisation_annuelle]
        G2[tonnages_par_flux]
        G3[colonnes_par_commune]
        G4[colonnes_geo<br/>déchèterie + cercana · vecinos 300 m]
        G5[dq_tonnages_non_mappes]
    end

    subgraph LKS[Looker Studio]
        P1[Pág. 1 Valorización]
        P2[Pág. 2 Mapa puntos de aporte]
        P3[Pág. 3 Observabilidad]
    end

    A1 --> R1 --> B1 --> S1
    A2 --> R2 --> B2 --> S2
    A3 --> R3 --> B3 --> S3
    M --> S3
    S2 --> S3
    S3 --> G1 & G2 & G5
    S1 --> G3
    S1 & S2 --> G4
    G1 & G2 --> P1
    G3 & G4 --> P2
    LOGS[(ops_logs.v_runs_summary)] --> P3
```

## Secuencia temporal de una ejecución diaria

```mermaid
sequenceDiagram
    autonumber
    participant SCH as Airflow
    participant JOB as Cloud Run Job
    participant API as API Nantes
    participant GCS as Cloud Storage
    participant LOG as Cloud Logging
    participant BQ as dbt → BigQuery
    participant LS as Looker Studio
    SCH->>JOB: 05:00 POST :run
    loop 3 datasets
        JOB->>API: GET /exports/json
        API-->>JOB: JSON
        JOB->>GCS: put raw/<ds>/ingestion_date=D/<ds>.ndjson (overwrite)
        JOB->>LOG: {"severity":"INFO","message":"dataset ingested","rows":N}
    end
    JOB->>LOG: run finished (SUCCESS/FAILED) · exit code
    SCH->>BQ: solo si ingest OK: dbt test sources → seed → run → test
    BQ->>BQ: staging → intermediate → marts (gold)
    LS->>BQ: consulta al abrir el informe (caché ~12h configurable)
```

## Transformaciones y reglas de negocio
| Paso | Regla | Motivo |
|---|---|---|
| stg_colonnes | Clave técnica `colonne_key` = hash(id, id_ancien, tipo, lat, lon); solo se quitan copias exactas | La fuente trae **96 id nulos** y **10 id repetidos**, algunos en colonnes distintas: deduplicar por id perdía 105 colonnes |
| marts | macro `distance_m` (`ST_DISTANCE` en BigQuery) | Distancias geo portables entre motores |
| int_tonnages_long | macro `unpivot_union` sobre 20 columnas de flujo | Formato largo = agregable y filtrable por flujo |
| int_tonnages_long | `est_valorise = 0` si flujo ∈ var `flux_non_valorises` (tout_venant, amiante) | **Supuesto del POC**, a validar con negocio |
| int_tonnages_long | join con el seed `ref_decheterie_mapping` | Los nombres **no coinciden** entre datasets ("Orvault" vs "d'Orvault") |
| gold | `taux = SUM(valorisé)/SUM(total)` | Nunca promediar ratios |

## Números de referencia (ejecución local, 2026‑11‑30)
`python validation/reference_local.py data_local/raw` — idénticos a los de `dbt build --target local` (reconciliados con `validation/compare.py`)

| Métrica | Valor |
|---|---|
| colonnes (sin copias exactas) | 2 757 |
| déchèteries/écopoints | 15 |
| tonnes 2012‑2024 | 1 534 618.53 |
| tasa de valorización global | 78.09 % |
| distancia media colonne → déchèterie | 2 069 m |
| colonnes a > 3 km de una déchèterie | 511 |

Tonnages sin sitio mapeado: "Déchèterie Nantes", "Déchèterie Mauves sur Loire", "Ecopoint Viarme" → aparecen en `gold.dq_tonnages_non_mappes`.
