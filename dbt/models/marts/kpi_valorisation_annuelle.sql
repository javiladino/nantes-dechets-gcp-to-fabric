-- Tasa = SUM(valorizado) / SUM(total). Nunca la media de tasas.
select
    annee,
    decheterie_ecopoint,
    site_id,
    sum(tonnes)                                          as tonnes_total,
    sum(tonnes * est_valorise)                           as tonnes_valorisees,
    sum(tonnes * est_valorise) / nullif(sum(tonnes), 0)  as taux_valorisation
from {{ ref('int_tonnages_long') }}
group by annee, decheterie_ecopoint, site_id
