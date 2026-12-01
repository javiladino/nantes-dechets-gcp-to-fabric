"""
Ejecuta validation/checks.sql en BigQuery y escribe metric,value en un CSV (entrada de compare.py).

Uso: GCP_PROJECT=mi-proyecto python validation/run_checks_bigquery.py salida.csv
Credenciales: ADC (gcloud auth application-default login) o cuenta de servicio.
"""
import csv
import os
import re
import sys
from pathlib import Path

from google.cloud import bigquery

project = os.environ["GCP_PROJECT"]
sql = Path(__file__).with_name("checks.sql").read_text(encoding="utf-8")
sql = "\n".join(l for l in sql.splitlines() if not l.strip().startswith("--"))
# Dialecto: DOUBLE -> FLOAT64 y schemas calificados con el proyecto
sql = sql.replace("AS DOUBLE", "AS FLOAT64")
sql = re.sub(r"\b(silver|gold)\.", rf"`{project}.\1`.", sql)

rows = bigquery.Client(project=project).query(sql, location="europe-west9").result()
with open(sys.argv[1], "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["metric", "value"])
    for r in rows:
        w.writerow([r["metric"], r["value"]])
print(f"checks BigQuery -> {sys.argv[1]}")
