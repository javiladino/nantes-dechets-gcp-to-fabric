select commune, type_dechet, count(*) as nb_colonnes, sum(volume_m3) as volume_total_m3
from {{ ref('stg_colonnes') }}
group by commune, type_dechet
