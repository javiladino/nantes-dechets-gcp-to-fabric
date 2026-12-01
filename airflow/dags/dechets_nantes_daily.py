"""
DAG diario: ingesta API Nantes -> dbt (seed, run, test) -> reconciliación -> docs.

Sustituye a Cloud Scheduler + Scheduled Query: las dependencias son por ÉXITO de la tarea anterior,
no por horario. Si la ingesta falla, dbt no corre sobre datos incompletos.

El mismo DAG sirve para los tres destinos cambiando el parámetro `target`:
  local    -> NDJSON en data_local/ + DuckDB      (desarrollo, sin cloud)
  bigquery -> GCS + BigQuery                     (sistema origen)
  fabric   -> Lakehouse + Fabric Warehouse       (destino; ver fabric/README.md)
"""
import json
import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

PROJECT = os.environ.get("PROJECT_DIR", "/opt/project")
DBT_BIN = "/opt/dbt-venv/bin/dbt"
DBT_DIR = f"{PROJECT}/dbt"


def log_failure(context):
    """Log estructurado (mismo formato que la ingesta) -> fácil de buscar/enviar a una herramienta de alertas.
    Aquí se conectaría Slack/Teams/email (SlackNotifier, EmailOperator...)."""
    ti = context["task_instance"]
    print(json.dumps({
        "severity": "ERROR", "message": "task failed", "pipeline": "nantes-dechets",
        "dag_id": ti.dag_id, "task_id": ti.task_id, "run_id": context["run_id"],
        "try_number": ti.try_number, "error": str(context.get("exception")),
    }, ensure_ascii=False))


default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": log_failure,
}

# Variables de entorno comunes para dbt (target, rutas)
dbt_env = {
    "DBT_TARGET": "{{ params.target }}",
    "RAW_PATH": f"{PROJECT}/data_local/raw",
    "DUCKDB_PATH": f"{PROJECT}/data_local/dechets.duckdb",
    "DBT_PROFILES_DIR": DBT_DIR,
    "GCP_PROJECT": os.environ.get("GCP_PROJECT", ""),
}

with DAG(
    dag_id="dechets_nantes_daily",
    description="Ingesta + transformación dbt de datos de residuos de Nantes Métropole",
    schedule="0 5 * * *",                    # 05:00 Europe/Paris (timezone por defecto del entorno)
    start_date=datetime(2026, 11, 1),
    catchup=False,                            # True + start_date => backfill automático de días pasados
    max_active_runs=1,                        # evita dos runs escribiendo el mismo DuckDB/tablas
    default_args=default_args,
    params={"target": Param(os.environ.get("DBT_TARGET", "local"), enum=["local", "bigquery", "fabric"])},
    tags=["nantes", "dbt", "poc"],
) as dag:

    # 1) Ingesta: mismo script que el Cloud Run Job. {{ ds }} = fecha lógica del run (idempotencia/backfill).
    ingest = BashOperator(
        task_id="ingest_api",
        bash_command=(
            "{% if params.target == 'local' %}"
            f"python {PROJECT}/gcp/ingestion/main.py --local {PROJECT}/data_local"
            "{% elif params.target == 'bigquery' %}"
            f"BUCKET={os.environ.get('GCS_BUCKET', '')} python {PROJECT}/gcp/ingestion/main.py"
            "{% else %}"
            "echo 'Fabric: la ingesta la hace el notebook 01_ingest_api (lanzado desde un Data Pipeline o "
            "con el operador de Fabric).' "
            "{% endif %}"
        ),
        env={"RUN_DATE": "{{ ds }}"},
        append_env=True,
        execution_timeout=timedelta(minutes=10),
    )

    def dbt(task_id, cmd, **kw):
        return BashOperator(
            task_id=task_id,
            bash_command=f"cd {DBT_DIR} && {DBT_BIN} {cmd} --target {{{{ params.target }}}}",
            env=dbt_env, append_env=True, **kw,
        )

    # 2) Tests sobre las fuentes ANTES de transformar (calidad de entrada; los avisos no bloquean)
    source_tests = dbt("dbt_test_sources", "test --select source:*")
    # 3) Seeds (tabla de mapeo de déchèteries)
    seed = dbt("dbt_seed", "seed")
    # 4) Modelos staging -> intermediate -> marts
    run = dbt("dbt_run", "run")
    # 5) Tests de modelos: si un test en severidad error falla, la tarea falla y se alerta
    model_tests = dbt("dbt_test_models", "test --exclude source:*", retries=0)

    # 6) Reconciliación: métricas de control contra la referencia (local: DuckDB; bigquery: BigQuery)
    reconcile = BashOperator(
        task_id="reconcile",
        bash_command=(
            "{% if params.target == 'local' %}"
            f"cd {DBT_DIR} && python {PROJECT}/validation/reference_local.py {PROJECT}/data_local/raw && "
            f"/opt/dbt-venv/bin/python {PROJECT}/validation/run_checks_duckdb.py "
            f"{PROJECT}/data_local/dechets.duckdb {PROJECT}/data_local/duckdb_checks.csv && "
            f"python {PROJECT}/validation/compare.py {PROJECT}/validation/expected_summary.csv "
            f"{PROJECT}/data_local/duckdb_checks.csv"
            "{% elif params.target == 'bigquery' %}"
            f"python {PROJECT}/validation/run_checks_bigquery.py {PROJECT}/data_local/bq_checks.csv && "
            f"python {PROJECT}/validation/compare.py {PROJECT}/validation/expected_summary.csv "
            f"{PROJECT}/data_local/bq_checks.csv --tol 0.005"
            "{% else %}echo 'Fabric: reconciliación BigQuery vs Fabric con validation/compare.py'{% endif %}"
        ),
        env=dbt_env, append_env=True, retries=0,
    )

    # 7) Documentación + linaje (target/index.html)
    docs = dbt("dbt_docs_generate", "docs generate", retries=0)

    ingest >> source_tests >> seed >> run >> model_tests >> reconcile >> docs
