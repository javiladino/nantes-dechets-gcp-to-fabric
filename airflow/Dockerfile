FROM apache/airflow:3.1.3-python3.12

# dbt va en su PROPIO virtualenv: evita conflictos de dependencias entre Airflow y dbt
# (buena práctica; Cosmos/astro también lo recomiendan). Airflow lo llama por ruta absoluta.
USER root
RUN python -m venv /opt/dbt-venv && chown -R airflow: /opt/dbt-venv
USER airflow
RUN /opt/dbt-venv/bin/pip install --no-cache-dir \
      "dbt-core~=1.12.0" "dbt-duckdb~=1.11.0" "dbt-bigquery~=1.11.0"

# Dependencias del script de ingesta (se ejecuta con el Python de Airflow)
RUN pip install --no-cache-dir requests google-cloud-storage google-cloud-bigquery
