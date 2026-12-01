"""Ejecuta validation/checks.sql sobre el DuckDB local y guarda el resultado (metric,value) en CSV.
Debe ejecutarse desde la carpeta dbt/ (las vistas staging usan rutas relativas a ella si RAW_PATH es relativa).
Uso: python run_checks_duckdb.py <db.duckdb> <salida.csv>"""
import csv
import os
import sys

import duckdb

db, out = sys.argv[1], sys.argv[2]
sql = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "checks.sql"), encoding="utf-8").read()
rows = duckdb.connect(db, read_only=True).sql(sql.split(";")[0]).fetchall()
with open(out, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["metric", "value"])
    w.writerows(rows)
print(f"{len(rows)} métricas -> {out}")
