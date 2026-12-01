"""
Reconciliación origen vs destino durante la fase de "run en paralelo" de la migración.

1. Ejecutar validation/checks.sql en BigQuery  -> exportar resultado a bq.csv   (metric,value)
2. Ejecutar validation/checks.sql en el SQL endpoint del Lakehouse Fabric -> fabric.csv
3. python validation/compare.py bq.csv fabric.csv [--tol 0.001]

Sale con código 1 si alguna métrica difiere más de la tolerancia relativa (bloquea el cutover).
"""
import argparse
import csv


def load(p):
    with open(p, encoding="utf-8") as f:
        return {r["metric"]: float(r["value"]) for r in csv.DictReader(f)}


ap = argparse.ArgumentParser()
ap.add_argument("source")
ap.add_argument("target")
ap.add_argument("--tol", type=float, default=0.001, help="tolerancia relativa (0.1 %% por defecto)")
a = ap.parse_args()

src, tgt = load(a.source), load(a.target)
ko = 0
print(f"{'metric':34s}{'source':>16s}{'target':>16s}  status")
for m in sorted(src.keys() | tgt.keys()):
    s, t = src.get(m), tgt.get(m)
    ok = s is not None and t is not None and abs(s - t) <= a.tol * max(abs(s), 1)
    ko += not ok
    print(f"{m:34s}{s if s is not None else '-':>16}{t if t is not None else '-':>16}  {'OK' if ok else 'KO'}")
print(f"\n{ko} métrica(s) KO")
raise SystemExit(1 if ko else 0)
