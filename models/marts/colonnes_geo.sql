-- Cada colonne con su déchèterie más cercana y el nº de colonnes del mismo tipo a <= 300 m.
-- distance_m() es una macro: ST_DISTANCE en BigQuery, Haversine en DuckDB/Fabric.
with c as (select * from {{ ref('stg_colonnes') }}),
d as (select * from {{ ref('stg_decheteries') }}),

dist as (
    select
        c.colonne_key,
        d.nom as decheterie_proche,
        {{ distance_m('c.lat', 'c.lon', 'd.lat', 'd.lon') }} as distance_m
    from c cross join d                                   -- 2 652 x 15 filas: barato
),
nearest as (
    select colonne_key, decheterie_proche, distance_m,
           row_number() over (partition by colonne_key order by distance_m) as rn
    from dist
),
voisins as (
    select c.colonne_key, count(c2.colonne_key) as nb_voisins_300m
    from c
    left join c as c2
      on  c2.type_dechet = c.type_dechet
      and c2.colonne_key <> c.colonne_key
      and abs(c2.lat - c.lat) < 0.003                     -- pre-filtro bounding box (~330 m)
      and abs(c2.lon - c.lon) < 0.005
      and {{ distance_m('c.lat', 'c.lon', 'c2.lat', 'c2.lon') }} <= 300
    group by c.colonne_key
)
select
    c.colonne_key, c.id_colonne_metier, c.type_dechet, c.type_colonne, c.commune, c.adresse, c.lat, c.lon,
    n.decheterie_proche,
    round(n.distance_m, 0) as distance_decheterie_m,
    v.nb_voisins_300m
from c
join nearest n on n.colonne_key = c.colonne_key and n.rn = 1
join voisins v on v.colonne_key = c.colonne_key
