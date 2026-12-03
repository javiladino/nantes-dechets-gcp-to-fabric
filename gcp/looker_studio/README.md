# Dashboard Looker Studio — paso a paso (≈ 30 min)

**Informe publicado:** https://datastudio.google.com/reporting/2d0c5f7f-8695-42e2-a655-809ed2353b86

Objetivo: 3 páginas sobre `gold` y `ops_logs`, con los mismos KPI que luego se reconstruyen en Power BI
(taux global **78,1 %**, **1 534 618 t**, **2 757** colonnes, **511** a > 3 km).

## 0. Conexión
1. [lookerstudio.google.com](https://lookerstudio.google.com) → **Crear → Informe** → conector **BigQuery**
   → *Mis proyectos* → proyecto del POC → dataset `gold` → `kpi_valorisation_annuelle` → **Añadir**.
2. **Recurso → Gestionar fuentes de datos añadidas → Añadir** las demás:
   `gold.tonnages_par_flux`, `gold.colonnes_geo`, `gold.colonnes_par_commune`,
   `gold.dq_tonnages_non_mappes`, `ops_logs.v_runs_summary`.
3. En cada fuente, **Credenciales de datos: Propietario** (los lectores no necesitan acceso a BigQuery).
   → En la migración esto se traduce en el modelo de seguridad de Power BI (workspace roles / RLS).

## 1. Campos calculados (en la fuente, no en el gráfico → reutilizables)
| Fuente | Campo | Fórmula | Tipo |
|---|---|---|---|
| kpi_valorisation_annuelle | `Taux valorisation` | `SUM(tonnes_valorisees) / SUM(tonnes_total)` | Porcentaje |
| colonnes_geo | `Position` | `CONCAT(lat, ",", lon)` | Geo → Latitud, longitud |
| colonnes_geo | `Plus de 3 km` | `IF(distance_decheterie_m > 3000, 1, 0)` | Número |

> **Regla de negocio:** el taux es `SUM/SUM`, **nunca** `AVG(taux_valorisation)` (media de ratios = error
> clásico: daría el mismo peso a una déchèterie pequeña que a una grande). Es la medida `[Taux]` en DAX.
> Para contar colonnes usar `COUNT(colonne_key)`, **no** `id_colonne_metier` (96 id nulos en la fuente).

## Página 1 · Valorisation

![Página 1 · Valorisation](../../docs/img/looker_1_valorisation.png)

| Visual | Fuente | Configuración |
|---|---|---|
| Scorecard "Tonnes total" | kpi_valorisation_annuelle | `tonnes_total` (SUM), formato compacto |
| Scorecard "Taux de valorisation" | idem | `Taux valorisation` → debe mostrar **78,1 %** sin filtros |
| Serie temporal | idem | dimensión `annee`; métricas `tonnes_total`, `tonnes_valorisees` |
| Barras apiladas 100 % | tonnages_par_flux | dimensión `annee`, desglose `flux`, métrica `tonnes` |
| Tabla con barras | kpi_valorisation_annuelle | `decheterie_ecopoint` × `tonnes_total`, `Taux valorisation` (formato condicional) |
| Controles | — | lista desplegable `annee` y `decheterie_ecopoint` (aplican a la página) |

## Página 2 · Points d'apport volontaire

![Página 2 · Points d'apport volontaire](../../docs/img/looker_2_points_apport.png)

| Visual | Fuente | Configuración |
|---|---|---|
| Google Maps (burbujas) | colonnes_geo | ubicación `Position`; color `type_dechet`; tooltip `adresse`, `decheterie_proche`, `distance_decheterie_m` |
| Scorecard "Colonnes" | colonnes_geo | `COUNT(colonne_key)` → **2 757** |
| Scorecard "> 3 km" | colonnes_geo | `Plus de 3 km` (SUM) → **511** |
| Barras | colonnes_par_commune | `commune` × `nb_colonnes`, desglose `type_dechet`, orden desc |
| Control | — | lista `commune`, lista `type_dechet` |

## Página 3 · Qualité & observabilité

![Página 3 · Qualité & observabilité](../../docs/img/looker_3_qualite.png)

| Visual | Fuente | Configuración |
|---|---|---|
| Tabla | ops_logs.v_runs_summary | `started_at`, `status`, `rows_ingested`, `nb_errors`, `nb_warnings`; orden `started_at` desc |
| Serie temporal | idem | `started_at` (día) × `rows_ingested` |
| Tabla "Tonnages non mappés" | gold.dq_tonnages_non_mappes | `decheterie_ecopoint`, `nb_lignes`, `tonnes` (3 sitios conocidos) |

## Validación
Sin filtros, los scorecards deben coincidir con `validation/expected_summary.csv`. Si no coinciden,
revisar el tipo de agregación (SUM vs AVG) del campo antes que los datos: dbt ya está reconciliado.

**Caso real en este POC:** el scorecard de taux mostraba **73,60 %** en vez de **78,09 %**. Causa: se usó
la columna `taux_valorisation` con la agregación por defecto (`AVG`) = media de ratios por
déchèterie-año, que da el mismo peso a un sitio de 500 t que a uno de 20 000 t. Comprobación en BigQuery:
```sql
SELECT ROUND(SUM(tonnes_valorisees)/SUM(tonnes_total), 4) AS sum_sum,     -- 0.7809 ✔
       ROUND(AVG(taux_valorisation), 4)                    AS avg_ratio    -- 0.7360 ✘
FROM gold.kpi_valorisation_annuelle;
```
Corrección: usar el campo calculado `Taux valorisation` (`SUM/SUM`). En Power BI el mismo error aparece
si se arrastra la columna en vez de la medida `[Taux]`.

## Para la migración a Power BI
Haz capturas de cada página y apunta cada campo calculado: es el **inventario** que se reconstruye en
Power BI (`fabric/powerbi/medidas.dax`). Equivalencias: campo calculado → medida DAX · fuente BigQuery →
modelo semántico Direct Lake · credenciales Propietario → permisos del workspace.
