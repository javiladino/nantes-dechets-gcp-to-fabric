#!/usr/bin/env bash
# Despliegue end-to-end del lado GCP. Requisitos: gcloud, terraform, bq, envsubst; facturación activa.
# Uso: PROJECT_ID=mi-proyecto ./deploy.sh
set -euo pipefail
: "${PROJECT_ID:?define PROJECT_ID}"
REGION="${REGION:-europe-west9}"
cd "$(dirname "$0")"

gcloud config set project "$PROJECT_ID"

# 1) Infra base (sin el job aún no existe la imagen: se crea el repo primero)
terraform -chdir=terraform init -input=false
terraform -chdir=terraform apply -auto-approve -var "project_id=$PROJECT_ID" \
  -target=google_project_service.apis -target=google_artifact_registry_repository.repo

# 2) Build & push de la imagen con Cloud Build
IMAGE="$REGION-docker.pkg.dev/$PROJECT_ID/nantes-dechets/ingestion:latest"
gcloud builds submit ingestion --tag "$IMAGE"

# 3) Resto de la infra
terraform -chdir=terraform apply -auto-approve -var "project_id=$PROJECT_ID"
export project="$PROJECT_ID" bucket="$(terraform -chdir=terraform output -raw bucket)"

# 4) Primera ingesta + external tables bronze (lo único que queda fuera de dbt: apuntan a GCS)
gcloud run jobs execute dechets-ingestion --region "$REGION" --wait
envsubst < sql/01_bronze_external_tables.sql | bq query --use_legacy_sql=false --location="$REGION"

# 5) Transformaciones con dbt (seed + modelos + tests) contra BigQuery
#    (requiere: pip install dbt-bigquery ; gcloud auth application-default login)
(cd ../dbt && DBT_TARGET=bigquery GCP_PROJECT="$PROJECT_ID" dbt build --profiles-dir .)

echo "Orquestación diaria: Airflow (airflow/), DAG dechets_nantes_daily con param target=bigquery."
echo "Vistas de logs cuando el sink haya escrito (~minutos):"
echo "  envsubst < sql/04_ops_logs_views.sql | bq query --use_legacy_sql=false --location=$REGION"
