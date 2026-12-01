"""
Cálculo de referencia en Python puro (sin cloud) a partir de los NDJSON de data_local/.
Sirve para: (1) entender las transformaciones, (2) tener los números "esperados" con los que
comparar BigQuery y Fabric. Genera validation/expected_*.csv

Uso:  python validation/reference_local.py data_local/raw
"""
import csv
import glob
import json
import math
import os
import sys
from collections import defaultdict

RAW = sys.argv[1] if len(sys.argv) > 1 else "data_local/raw"
OUT = os.path.dirname(os.path.abspath(__file__))
NON_VALORISE = {"tout_venant", "amiante"}


def latest(name):
    files = sorted(glob.glob(f"{RAW}/{name}/ingestion_date=*/*.ndjson"))
    with open(files[-1], encoding="utf-8") as f:
        return [json.loads(l) for l in f if l.strip()]


def write(name, header, rows):
    with open(os.path.join(OUT, f"expected_{name}.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def haversine(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (a["lat"], a["lon"], b["lat"], b["lon"]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371000 * math.asin(math.sqrt(h))


# Misma regla que dbt stg_colonnes: clave = (id, id_ancien, tipo, lat, lon); solo se quitan copias exactas
colonnes = {}
for r in latest("colonnes_apport_volontaire"):
    g = r["geo_point_2d"]
    key = (r.get("id_colonne"), r.get("id_colonne_ancien"), (r.get("type_dechet") or "").strip(),
           round(g["lat"], 6), round(g["lon"], 6))
    colonnes[key] = r
dech = latest("decheteries_ecopoints")
tonn = latest("tonnages_decheteries")

# --- tonnages ancho -> largo + KPI valorisation
kpi = defaultdict(lambda: [0.0, 0.0])
flux_tot = defaultdict(float)
for r in tonn:
    for k, v in r.items():
        if k in ("decheterie_ecopoint", "annee", "_ingestion_ts") or v is None:
            continue
        key = (int(r["annee"]), r["decheterie_ecopoint"])
        kpi[key][0] += v
        if k not in NON_VALORISE:
            kpi[key][1] += v
        flux_tot[(int(r["annee"]), k)] += v
write("kpi_valorisation_annuelle", ["annee", "decheterie_ecopoint", "tonnes_total", "tonnes_valorisees", "taux"],
      [[a, d, round(t, 2), round(v, 2), round(v / t, 4) if t else None] for (a, d), (t, v) in sorted(kpi.items())])
write("tonnages_par_flux", ["annee", "flux", "tonnes"], [[a, f, round(t, 2)] for (a, f), t in sorted(flux_tot.items())])

# --- colonnes par commune
cc = defaultdict(int)
for r in colonnes.values():
    cc[(r["commune"].strip(), r["type_dechet"].strip())] += 1
write("colonnes_par_commune", ["commune", "type_dechet", "nb_colonnes"], [[c, t, n] for (c, t), n in sorted(cc.items())])

# --- distancia a la déchèterie más cercana
pts = [{"id": k, "lat": r["geo_point_2d"]["lat"], "lon": r["geo_point_2d"]["lon"]} for k, r in colonnes.items()]
sites = [{"nom": d["nom"], "lat": d["geo_point_2d"]["lat"], "lon": d["geo_point_2d"]["lon"]} for d in dech]
far = 0
for p in pts:
    p["d"] = min(haversine(p, s) for s in sites)
    far += round(p["d"]) > 3000  # misma regla que gold: se compara la distancia YA redondeada

# --- resumen (lo que se compara en la reconciliación)
total_t = sum(t for t, _ in kpi.values())
total_v = sum(v for _, v in kpi.values())
summary = [
    ["nb_colonnes", len(colonnes)],
    ["nb_decheteries", len(dech)],
    ["nb_lignes_tonnages_brut", len(tonn)],
    ["tonnes_total_toutes_annees", round(total_t, 2)],
    ["taux_valorisation_global", round(total_v / total_t, 4)],
    ["distance_moy_decheterie_m", round(sum(p["d"] for p in pts) / len(pts))],
    ["nb_colonnes_a_plus_de_3km", far],
]
write("summary", ["metric", "value"], summary)
for m, v in summary:
    print(f"{m:32s} {v}")
