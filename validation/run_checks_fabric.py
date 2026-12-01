"""
Ejecuta validation/checks.sql en el Fabric Warehouse y escribe metric,value en un CSV (entrada de compare.py).

Uso (desde dbt/, con FABRIC_SQL_ENDPOINT y FABRIC_AUTH definidos):
    ../.venv-dbt/bin/python ../validation/run_checks_fabric.py ../data_local/fabric_checks.csv
Reutiliza la conexión del perfil dbt (target fabric), así no hay una segunda configuración de credenciales.
"""
import csv
import subprocess
import sys
from pathlib import Path

sql = Path(__file__).with_name("checks.sql").read_text(encoding="utf-8")
sql = "\n".join(l for l in sql.splitlines() if not l.strip().startswith("--"))
sql = sql.replace("AS DOUBLE", "AS FLOAT").rstrip().rstrip(";")   # T-SQL
# dbt show añade TOP/ORDER BY, inválido directamente sobre un UNION en T-SQL -> subconsulta
sql = f"SELECT metric, value FROM (\n{sql}\n) AS checks"

out = subprocess.run(
    [str(Path(sys.executable).with_name("dbt")), "show", "--profiles-dir", ".", "--target", "fabric",
     "--inline", sql, "--limit", "100", "--output", "json", "--quiet"],
    capture_output=True, text=True, check=True,
).stdout
import json  # noqa: E402

rows = json.loads(out)["show"]
with open(sys.argv[1], "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["metric", "value"])
    for r in rows:
        w.writerow([r["metric"], r["value"]])
print(f"checks Fabric -> {sys.argv[1]}")
