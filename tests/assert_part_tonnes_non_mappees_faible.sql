-- Aviso si más del 15 % de las toneladas no se pueden asignar a un sitio del referencial.
{{ config(severity='warn') }}
select sum(case when site_id is null then tonnes else 0 end) / sum(tonnes) as part_non_mappee
from {{ ref('int_tonnages_long') }}
having sum(case when site_id is null then tonnes else 0 end) / sum(tonnes) > 0.15
