select annee, flux, est_valorise, sum(tonnes) as tonnes
from {{ ref('int_tonnages_long') }}
group by annee, flux, est_valorise
