-- Coordenadas plausibles (bounding box amplio de Nantes Métropole): detecta lat/lon invertidos o a 0.
select id_colonne, lat, lon
from {{ ref('stg_colonnes') }}
where lat not between 47.0 and 47.4
   or lon not between -1.9 and -1.3
