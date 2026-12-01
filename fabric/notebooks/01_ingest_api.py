# Fabric notebook (PySpark) — equivalente al Cloud Run Job de GCP.
# Adjuntar el Lakehouse "lh_dechets" como lakehouse por defecto del notebook.
# 1) Escribe el raw en Files/raw/... (misma estructura que GCS; también puede venir de un Shortcut a GCS)
# 2) Materializa las tablas Delta BRONZE (mismos nombres que la source dbt `bronze`), con lat/lon
#    APLANADOS (geo_point_2d_lat/_lon): el Warehouse/SQL endpoint no expone bien los STRUCT.
# Silver y gold ya NO son notebooks: los construye dbt (target fabric) en el Warehouse.

import datetime as dt
import json
import time
import uuid

import requests
from notebookutils import mssparkutils  # disponible en el runtime de Fabric

# Parámetros (celda marcada como "parameters" => el pipeline puede sobrescribirlos)
run_date = dt.date.today().isoformat()
run_id = str(uuid.uuid4())

API = "https://data.nantesmetropole.fr/api/explore/v2.1/catalog/datasets/{id}/exports/json"
DATASETS = {
    "colonnes_apport_volontaire": "244400404_localisation-des-colonnes-apports-volontaires-de-nantes-metropole",
    "decheteries_ecopoints": "244400404_decheteries-ecopoints-nantes-metropole",
    "tonnages_decheteries": "244400404_decheteries-ecopoints-nantes-metropole-tonnages",
}

ingestion_ts = dt.datetime.now(dt.timezone.utc).isoformat()
log_rows = []  # equivalente a los logs estructurados de Cloud Logging -> tabla Delta ops_pipeline_log


def log(severity, message, **f):
    entry = {"ts": dt.datetime.now(dt.timezone.utc).isoformat(), "severity": severity, "message": message,
             "run_id": run_id, "pipeline": "nantes-dechets", "component": "ingestion", **f}
    print(json.dumps(entry, ensure_ascii=False))
    log_rows.append(entry)


failed = 0
for name, ds_id in DATASETS.items():
    t = time.time()
    try:
        rows = requests.get(API.format(id=ds_id), timeout=60).json()
        payload = "\n".join(json.dumps({**r, "_ingestion_ts": ingestion_ts}, ensure_ascii=False) for r in rows)
        path = f"Files/raw/{name}/ingestion_date={run_date}/{name}.ndjson"
        mssparkutils.fs.put(path, payload, overwrite=True)  # idempotente
        log("INFO", "dataset ingested", dataset=name, rows=len(rows), uri=path,
            duration_s=round(time.time() - t, 2), status="SUCCESS")
    except Exception as e:  # noqa: BLE001
        failed += 1
        log("ERROR", "dataset failed", dataset=name, error=str(e), status="FAILED")

log("ERROR" if failed else "INFO", "run finished", status="FAILED" if failed else "SUCCESS", failed=failed)

# Persistir logs en Delta (append) -> consultables por SQL endpoint y Power BI (página Observabilidad)
schema = "ts string, severity string, message string, run_id string, pipeline string, component string, " \
         "dataset string, rows long, uri string, duration_s double, status string, error string, failed long"
cols = [c.split()[0] for c in schema.split(", ")]
(spark.createDataFrame([[r.get(c) for c in cols] for r in log_rows], schema)
      .write.mode("append").saveAsTable("ops_pipeline_log"))

# Bronze Delta (lo que lee dbt): última carga completa, overwrite => idempotente
from pyspark.sql import functions as F

for name in DATASETS:
    df = spark.read.json(f"Files/raw/{name}")   # descubre la columna ingestion_date por la carpeta
    if "geo_point_2d" in df.columns:
        df = (df.withColumn("geo_point_2d_lat", F.col("geo_point_2d.lat"))
                .withColumn("geo_point_2d_lon", F.col("geo_point_2d.lon"))
                .drop("geo_point_2d"))
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)

# Sincronizar el SQL analytics endpoint del Lakehouse ANTES de que dbt (Warehouse) lea bronze.
# La sincronización Delta -> SQL endpoint es asíncrona (minutos): sin esto, dbt puede leer metadatos
# atrasados o no ver las tablas ("Invalid object name"). API: POST .../sqlEndpoints/{id}/refreshMetadata
from notebookutils import credentials, runtime  # noqa: E402

FABRIC_API = "https://api.fabric.microsoft.com/v1"
ctx = runtime.context
ws_id, lh_id = ctx["currentWorkspaceId"], ctx["defaultLakehouseId"]
hdr = {"Authorization": f"Bearer {credentials.getToken('pbi')}"}
lh = requests.get(f"{FABRIC_API}/workspaces/{ws_id}/lakehouses/{lh_id}", headers=hdr, timeout=30).json()
sql_ep = lh["properties"]["sqlEndpointProperties"]["id"]
r = requests.post(f"{FABRIC_API}/workspaces/{ws_id}/sqlEndpoints/{sql_ep}/refreshMetadata",
                  headers=hdr, json={}, timeout=120)
if r.status_code == 202:  # operación larga: esperar a que termine
    for _ in range(60):
        time.sleep(int(r.headers.get("Retry-After", 5)))
        st = requests.get(r.headers["Location"], headers=hdr, timeout=30).json()
        if st.get("status") in ("Succeeded", "Failed"):
            break
r.raise_for_status() if r.status_code >= 400 else None
log("INFO", "sql endpoint refreshed", status="SUCCESS")

if failed:
    raise RuntimeError(f"{failed} dataset(s) en error")  # => la actividad del pipeline queda en Failed
mssparkutils.notebook.exit(run_id)
