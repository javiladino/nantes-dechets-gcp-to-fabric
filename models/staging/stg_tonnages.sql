-- Se mantiene el formato ancho; el paso a largo se hace en intermediate.
with src as (
    select * from {{ source('bronze', 'tonnages_decheteries') }}
)
select *
from src
where ingestion_date = (select max(ingestion_date) from src)
