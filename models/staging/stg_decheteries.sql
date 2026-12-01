with src as (
    select * from {{ source('bronze', 'decheteries_ecopoints') }}
)
select
    cast(identifiant as {{ dbt.type_int() }})       as site_id,
    trim(nom)                                       as nom,
    type                                            as type_site,
    commune,
    cast(code_postal as {{ dbt.type_string() }})    as code_postal,
    adresse,
    cast({{ geo_lat() }} as {{ dbt.type_float() }}) as lat,
    cast({{ geo_lon() }} as {{ dbt.type_float() }}) as lon,
    cast(ingestion_date as date)                    as ingestion_date
from src
where ingestion_date = (select max(ingestion_date) from src)
