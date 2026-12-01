"""
Cloud Run Job: ingesta de datos abiertos de Nantes Métropole (API Opendatasoft v2.1)
hacia Cloud Storage (capa RAW / bronze), con logging estructurado para Cloud Logging.

Ejecución local (sin GCP):   python main.py --local ./out
Ejecución en Cloud Run Job:  variables de entorno BUCKET (obligatoria) y RUN_DATE (opcional)

Cada línea impresa en stdout en formato JSON es parseada por Cloud Logging:
los campos `severity` y `message` se convierten en campos nativos del LogEntry
y el resto queda en `jsonPayload` -> consultable desde Logs Explorer y, vía
Log Router sink, desde BigQuery (dataset ops_logs).
"""
import argparse
import datetime as dt
import json
import os
import sys
import time
import uuid

import requests

API = "https://data.nantesmetropole.fr/api/explore/v2.1/catalog/datasets/{id}/exports/json"

DATASETS = {
    # nombre lógico          -> dataset_id en data.nantesmetropole.fr
    "colonnes_apport_volontaire": "244400404_localisation-des-colonnes-apports-volontaires-de-nantes-metropole",
    "decheteries_ecopoints": "244400404_decheteries-ecopoints-nantes-metropole",
    "tonnages_decheteries": "244400404_decheteries-ecopoints-nantes-metropole-tonnages",
}

RUN_ID = os.getenv("CLOUD_RUN_EXECUTION", str(uuid.uuid4()))


def log(severity: str, message: str, **fields):
    """Log estructurado: una línea JSON = un LogEntry en Cloud Logging."""
    entry = {
        "severity": severity,
        "message": message,
        "component": "ingestion",
        "pipeline": "nantes-dechets",
        "run_id": RUN_ID,
        **fields,
    }
    print(json.dumps(entry, ensure_ascii=False), flush=True)


def fetch(dataset_id: str, retries: int = 3) -> list[dict]:
    """El endpoint /exports devuelve el dataset completo (sin el límite de 100 de /records)."""
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(API.format(id=dataset_id), timeout=60)
            r.raise_for_status()
            return r.json()
        except requests.RequestException as e:
            log("WARNING", "fetch retry", dataset_id=dataset_id, attempt=attempt, error=str(e))
            time.sleep(2 ** attempt)
    raise RuntimeError(f"No se pudo descargar {dataset_id}")


def to_ndjson(rows: list[dict], ingestion_ts: str) -> str:
    # NDJSON es el formato que BigQuery carga de forma nativa (y Spark también).
    return "\n".join(json.dumps({**r, "_ingestion_ts": ingestion_ts}, ensure_ascii=False) for r in rows)


def write(target: str, path: str, payload: str, local: bool):
    if local:
        full = os.path.join(target, path)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w", encoding="utf-8") as f:
            f.write(payload)
        return full
    from google.cloud import storage  # import diferido: no hace falta en modo local

    blob = storage.Client().bucket(target).blob(path)
    blob.upload_from_string(payload, content_type="application/x-ndjson")
    return f"gs://{target}/{path}"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--local", help="carpeta local de salida (modo sin GCP)")
    args = p.parse_args()

    local = bool(args.local)
    target = args.local or os.environ["BUCKET"]
    run_date = os.getenv("RUN_DATE", dt.date.today().isoformat())
    ingestion_ts = dt.datetime.now(dt.timezone.utc).isoformat()

    log("INFO", "run started", run_date=run_date, target=target)
    t0, failed = time.time(), 0

    for name, dataset_id in DATASETS.items():
        t = time.time()
        try:
            rows = fetch(dataset_id)
            # Partición tipo Hive -> idempotente: re-ejecutar el mismo día sobrescribe el mismo fichero.
            path = f"raw/{name}/ingestion_date={run_date}/{name}.ndjson"
            uri = write(target, path, to_ndjson(rows, ingestion_ts), local)
            log("INFO", "dataset ingested", dataset=name, rows=len(rows), uri=uri,
                duration_s=round(time.time() - t, 2), status="SUCCESS")
            if not rows:
                log("WARNING", "dataset vacío", dataset=name)
        except Exception as e:  # noqa: BLE001
            failed += 1
            log("ERROR", "dataset failed", dataset=name, error=str(e), status="FAILED")

    status = "FAILED" if failed else "SUCCESS"
    log("ERROR" if failed else "INFO", "run finished", status=status, failed=failed,
        duration_s=round(time.time() - t0, 2))
    sys.exit(1 if failed else 0)  # exit != 0 => Cloud Run marca la ejecución como fallida


if __name__ == "__main__":
    main()
