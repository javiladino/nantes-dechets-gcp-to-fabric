-- Ancho (1 columna por flujo) -> largo (1 fila por sitio x año x flujo) + mapeo al referencial de sitios.
{%- set flux = ['bois', 'carton', 'papier', 'dechets_dangereux', 'deee', 'amiante', 'batteries',
                'cartouche_encre', 'extincteurs', 'huile', 'pneumatiques', 'dechets_verts', 'ferraille',
                'gravats', 'mobilier', 'reemploi', 'textiles', 'tout_venant', 'verre', 'placoplatre'] %}

with long as (
    {{ unpivot_union(ref('stg_tonnages'), ['decheterie_ecopoint', 'annee'], flux) }}
)
select
    l.decheterie_ecopoint,
    d.site_id,                                            -- NULL = sitio no mapeado (ver dq_tonnages_non_mappes)
    cast(l.annee as {{ dbt.type_int() }})                 as annee,
    l.flux,
    l.tonnes,
    -- 1/0 en vez de boolean: T-SQL no tiene tipo booleano en SELECT
    case when l.flux in ('{{ var("flux_non_valorises") | join("', '") }}') then 0 else 1 end as est_valorise
from long l
left join {{ ref('ref_decheterie_mapping') }} m on m.nom_tonnages = l.decheterie_ecopoint
left join {{ ref('stg_decheteries') }} d          on d.nom = m.nom_referentiel
where l.tonnes is not null
