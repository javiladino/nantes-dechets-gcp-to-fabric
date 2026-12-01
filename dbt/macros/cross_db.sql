{#
  Macros multi-dialecto: aquí se concentran las diferencias BigQuery / DuckDB / Fabric (T-SQL).
  Los modelos no saben en qué motor corren. Esto es lo que hace la migración barata.
#}

{# Esquemas exactos (silver, gold) en vez del prefijo por defecto de dbt (<target_schema>_silver) #}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {{ custom_schema_name if custom_schema_name else target.schema }}
{%- endmacro %}


{# Latitud / longitud: struct en BigQuery y DuckDB; columnas aplanadas en Fabric (el notebook las aplana) #}
{% macro geo_lat(col='geo_point_2d') -%}
  {{ return(adapter.dispatch('geo_lat')(col)) }}
{%- endmacro %}
{% macro default__geo_lat(col) %}{{ col }}.lat{% endmacro %}
{% macro fabric__geo_lat(col) %}{{ col }}_lat{% endmacro %}

{% macro geo_lon(col='geo_point_2d') -%}
  {{ return(adapter.dispatch('geo_lon')(col)) }}
{%- endmacro %}
{% macro default__geo_lon(col) %}{{ col }}.lon{% endmacro %}
{% macro fabric__geo_lon(col) %}{{ col }}_lon{% endmacro %}


{# Distancia en metros entre dos puntos.
   BigQuery: función geo nativa (esferoide WGS84). Resto: Haversine (esfera) -> ~0.3 % de diferencia. #}
{% macro distance_m(lat1, lon1, lat2, lon2) -%}
  {{ return(adapter.dispatch('distance_m')(lat1, lon1, lat2, lon2)) }}
{%- endmacro %}

{% macro bigquery__distance_m(lat1, lon1, lat2, lon2) -%}
  ST_DISTANCE(ST_GEOGPOINT({{ lon1 }}, {{ lat1 }}), ST_GEOGPOINT({{ lon2 }}, {{ lat2 }}))
{%- endmacro %}

{% macro default__distance_m(lat1, lon1, lat2, lon2) -%}
  (2 * 6371000 * ASIN(SQRT(
      POWER(SIN(RADIANS({{ lat2 }} - {{ lat1 }}) / 2), 2)
    + COS(RADIANS({{ lat1 }})) * COS(RADIANS({{ lat2 }}))
    * POWER(SIN(RADIANS({{ lon2 }} - {{ lon1 }}) / 2), 2))))
{%- endmacro %}


{# Ancho -> largo de forma PORTABLE (UNION ALL): UNPIVOT tiene sintaxis distinta en cada motor #}
{% macro unpivot_union(relation, id_cols, value_cols, name_col='flux', value_col='tonnes') -%}
  {%- for c in value_cols %}
  SELECT {{ id_cols | join(', ') }},
         '{{ c }}' AS {{ name_col }},
         CAST({{ c }} AS {{ dbt.type_float() }}) AS {{ value_col }}
  FROM {{ relation }}
  {% if not loop.last %}UNION ALL{% endif %}
  {%- endfor %}
{%- endmacro %}
