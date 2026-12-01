-- Puntos de aporte voluntario: última foto + clave técnica + eliminación de copias exactas.
--
-- Calidad de la fuente (perfilado 2026-11-30, 2 762 filas):
--   * 96 filas con id_colonne NULL (84 tienen id_colonne_ancien)  -> NO se descartan: son colonnes reales
--   * 10 id_colonne repetidos: algunos son copias exactas (mismas coords), otros son colonnes DISTINTAS
--     que comparten id (p.ej. 00910 en dos calles)             -> deduplicar por id perdería colonnes
-- Decisión: clave técnica = hash(id, id_ancien, tipo, lat, lon); solo se eliminan copias exactas.
-- ROW_NUMBER en subconsulta en vez de QUALIFY: QUALIFY no existe en T-SQL (Fabric Warehouse).
with src as (
    select * from {{ source('bronze', 'colonnes_apport_volontaire') }}
),
latest as (
    select
        cast(id_colonne as {{ dbt.type_string() }})        as id_colonne,
        cast(id_colonne_ancien as {{ dbt.type_string() }}) as id_colonne_ancien,
        trim(type_dechet)                                  as type_dechet,
        type_colonne,
        cast(volume_colonne as {{ dbt.type_float() }})     as volume_m3,
        trim(adresse)                                      as adresse,
        trim(commune)                                      as commune,
        pole,
        operateur_collecte,
        cast(date_mise_en_place as date)                   as date_mise_en_place,
        cast({{ geo_lat() }} as {{ dbt.type_float() }})    as lat,
        cast({{ geo_lon() }} as {{ dbt.type_float() }})    as lon,
        cast(ingestion_date as date)                       as ingestion_date,
        _ingestion_ts
    from src
    where ingestion_date = (select max(ingestion_date) from src)
),
keyed as (
    select
        {{ dbt.hash(dbt.concat([
            "coalesce(id_colonne, '')", "'|'", "coalesce(id_colonne_ancien, '')", "'|'",
            "coalesce(type_dechet, '')", "'|'",
            "cast(round(lat, 6) as " ~ dbt.type_string() ~ ")", "'|'",
            "cast(round(lon, 6) as " ~ dbt.type_string() ~ ")"])) }} as colonne_key,
        coalesce(id_colonne, id_colonne_ancien)            as id_colonne_metier,
        latest.*
    from latest
),
ranked as (
    select keyed.*,
           row_number() over (partition by colonne_key order by _ingestion_ts desc) as rn
    from keyed
)
select colonne_key, id_colonne_metier, id_colonne, id_colonne_ancien, type_dechet, type_colonne,
       volume_m3, adresse, commune, pole, operateur_collecte, date_mise_en_place, lat, lon, ingestion_date
from ranked
where rn = 1
