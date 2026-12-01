-- Calidad de datos: tonnages cuyo sitio no existe en el referencial (visibles, no perdidos en silencio).
select decheterie_ecopoint, count(*) as nb_lignes, sum(tonnes) as tonnes
from {{ ref('int_tonnages_long') }}
where site_id is null
group by decheterie_ecopoint
