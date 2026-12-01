# 6. Preguntas frecuentes (FAQ técnico)

## Sobre el pipeline GCP
**¿Cómo se dispara el pipeline?** Un DAG de Airflow (Composer en producción, Docker en local) ejecuta la ingesta y, solo si termina bien, `dbt test` (fuentes) → `dbt seed` → `dbt run` → `dbt test`. En el diseño anterior eran Cloud Scheduler más una Scheduled Query, cada uno con su horario. Ver docs/07.

**¿Qué depende de qué?** API externa → Job → GCS → (external tables) → silver → gold → Looker. Los logs: Job → Cloud Logging → sink → `ops_logs` → página de observabilidad. La SA es la dependencia transversal (permisos).

**Punto débil de esa arquitectura** Ingesta y transformación están acopladas por *horario*, no por evento: si la ingesta tarda o falla, la Scheduled Query corre igual sobre datos viejos. En GCP se arregla con Workflows/Composer; en Fabric con dependencias `Succeeded`.

**¿Por qué external tables en bronze?** No duplican almacenamiento, el raw en GCS sigue siendo la fuente de verdad y se puede reprocesar. Contra: más lentas y sin caché; por eso silver/gold sí se materializan.

**¿Es idempotente?** Sí: el fichero raw se escribe en `ingestion_date=D` con overwrite, y silver/gold son `CREATE OR REPLACE`. Re-ejecutar el mismo día da el mismo resultado.

**¿Cómo haces un backfill?** Ejecutar el job con `RUN_DATE=YYYY-MM-DD` (`gcloud run jobs execute … --update-env-vars`). En Fabric: parámetro `run_date` del pipeline.

**¿Cómo llegan los logs a Cloud Logging?** Cloud Run captura stdout/stderr. Si cada línea es JSON, `severity` y `message` se mapean a campos del LogEntry y el resto queda en `jsonPayload`, consultable (`jsonPayload.dataset="tonnages_decheteries"`).

**¿Cómo detectas un fallo?** Exit code ≠ 0 → ejecución *Failed* en Cloud Run; log ERROR → métrica basada en logs → alert policy → email.

**¿Cuánto cuesta?** Casi 0: Cloud Run por segundo de CPU, GCS céntimos, BigQuery 1 TB/mes de consultas gratis (on-demand ≈ 6 $/TB después), Looker Studio gratis. En Fabric se paga capacidad (F2 ≈ 260 $/mes pay-as-you-go, se puede pausar) + licencias Power BI Pro para consumidores si la capacidad es < F64.

## Sobre los datos
**Problemas de calidad encontrados** (1) 96 `id_colonne` nulos y 10 id repetidos, algunos en colonnes distintas → clave técnica (hash de id + tipo + coordenadas) y solo se eliminan copias exactas. Lo detectaron los tests de fuente de dbt. (2) Nombres de déchèteries distintos entre datasets → tabla de mapeo; 3 sitios sin match se exponen en una tabla DQ en vez de perderse en silencio. (3) Tonnages en formato ancho → `UNPIVOT`. (4) `placoplatre` nulo en años antiguos (flujo nuevo).

**¿Cómo calculas la tasa de valorización?** `SUM(tonnes valorizadas)/SUM(tonnes totales)` — nunca la media de tasas. Valorizado = todo salvo tout-venant y amiante (supuesto a validar con negocio: p.ej. el tout-venant puede ir a valorización energética).

**Análisis geoespacial** Distancia de cada colonne a la déchèterie más cercana (`ST_DISTANCE`) y densidad de colonnes del mismo tipo en 300 m (`ST_DWITHIN`) → identificar zonas mal cubiertas (502 colonnes a > 3 km) o redundantes; base para optimizar rutas de recogida.

## Sobre la migración a Fabric
**¿Lakehouse o Warehouse?** Lakehouse si hay Python/Spark y datos semiestructurados (nuestro caso: JSON de API). Warehouse si el equipo vive en SQL y necesita T-SQL completo/transacciones multi-tabla. Ambos guardan Delta en OneLake y se pueden combinar.

**¿Cómo traes los datos históricos?** `EXPORT DATA` a Parquet en GCS → Shortcut de OneLake a GCS (sin copiar) → materializar en Delta. Ojo con egress y tipos (GEOGRAPHY, NUMERIC, nested).

**¿Qué no se traduce directamente?** GEOGRAPHY/ST_* (→ Haversine o Sedona), `QUALIFY`, `SAFE_*`, UDFs JavaScript, BigQuery ML, `ARRAY/STRUCT` profundos en T-SQL, scripting procedural de BQ.

**¿Cómo migras los logs?** Primero preguntar qué son "los logs". Operacional → Monitoring Hub. Logs de negocio → tabla Delta escrita por el pipeline (como `ops_pipeline_log`). Histórico → export Parquet. Eventos en streaming → Eventstream + Eventhouse (KQL). Alertas → Activator.

**¿Se puede convertir un Looker Studio a Power BI automáticamente?** No. Se reconstruye: inventario de visuales y campos calculados, modelo estrella, medidas DAX, validación visual a visual.

**Direct Lake vs Import vs DirectQuery** Direct Lake lee los Parquet/Delta de OneLake directamente a memoria: rendimiento de Import sin refresco programado. Si se superan límites (filas, memoria del SKU) cae a DirectQuery (fallback). Import sigue siendo válido para fuentes fuera de OneLake.

**¿Por qué Airflow + dbt y no X?** Ver tabla de justificación en docs/07 (sin Dataproc, sin Airbyte, sin Composer en el POC, Spark solo en Fabric para bronze).

**¿Cómo validas que la migración es correcta?** Run en paralelo + consultas de reconciliación idénticas en ambos lados (conteos, sumas, KPIs por año/sitio) + comparación automática con tolerancia (`validation/compare.py`) + aceptación de negocio.

**CI/CD en Fabric** Git integration por workspace (Azure DevOps/GitHub) + Deployment pipelines Dev → Test → Prod con reglas de parámetros (conexiones distintas por entorno). También existe `fabric-cicd` (Python) y provider Terraform.

**Seguridad** Entra ID; roles de workspace; compartir a nivel item; RLS/OLS en el semantic model; OneLake security para carpetas/tablas; Service Principal o Workspace Identity para conexiones; Key Vault para secretos. Región de capacidad en UE (France Central) por RGPD.

**Orquestación compleja (si usan Composer/Airflow)** Fabric tiene *Apache Airflow job* (Airflow gestionado) → se pueden portar DAGs; o reescribir en Data Pipelines.

## Preguntas clave para el discovery de una migración real
1. ¿Qué son exactamente "los logs"? ¿Volumen, retención, quién los consulta?
2. ¿Cuántos informes Looker Studio, cuántos usuarios, qué modo de credenciales?
3. ¿Orquestador actual (Scheduler, Composer, Workflows, Dataform/dbt)?
4. ¿Capacidad Fabric ya contratada? ¿SKU? ¿Región?
5. ¿Plazo, criterios de aceptación, quién valida los KPIs?
6. ¿Hay streaming (Pub/Sub) o solo batch?
7. ¿Acceso a GCP para inventario (`INFORMATION_SCHEMA`, Logging) desde el día 1?
