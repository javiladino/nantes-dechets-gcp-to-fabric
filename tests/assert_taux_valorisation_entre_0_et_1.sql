-- Test singular: devuelve filas = falla.
select *
from {{ ref('kpi_valorisation_annuelle') }}
where taux_valorisation < 0 or taux_valorisation > 1
