terraform {
  required_version = ">= 1.6"
  required_providers {
    google = { source = "hashicorp/google", version = "~> 6.0" }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

locals {
  bucket = "${var.project_id}-dechets-raw"
  image  = "${var.region}-docker.pkg.dev/${var.project_id}/nantes-dechets/ingestion:latest"
}

# ---------------------------------------------------------------- APIs
resource "google_project_service" "apis" {
  for_each = toset([
    "run.googleapis.com", "bigquery.googleapis.com", "artifactregistry.googleapis.com",
    "logging.googleapis.com", "monitoring.googleapis.com", "storage.googleapis.com",
    "cloudbuild.googleapis.com", # deploy.sh construye la imagen con Cloud Build
  ])
  service            = each.value
  disable_on_destroy = false
}

# ---------------------------------------------------------------- Identidad (mínimo privilegio)
resource "google_service_account" "pipeline" {
  account_id   = "sa-dechets-pipeline"
  display_name = "Pipeline déchets Nantes (ingesta + BQ)"
}

resource "google_project_iam_member" "pipeline_roles" {
  for_each = toset(["roles/bigquery.jobUser", "roles/run.invoker"]) # run.invoker: Airflow lanza el job
  project  = var.project_id
  role     = each.value
  member   = "serviceAccount:${google_service_account.pipeline.email}"
}

# ---------------------------------------------------------------- Storage (RAW / bronze)
resource "google_storage_bucket" "raw" {
  name                        = local.bucket
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = true # POC: permite terraform destroy
  lifecycle_rule {
    condition { age = 90 }
    action { type = "Delete" }
  }
}

resource "google_storage_bucket_iam_member" "pipeline_writer" {
  bucket = google_storage_bucket.raw.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.pipeline.email}"
}

# ---------------------------------------------------------------- BigQuery (medallion + logs)
resource "google_bigquery_dataset" "ds" {
  for_each                   = toset(["bronze", "silver", "gold", "ops_logs"])
  dataset_id                 = each.value
  location                   = var.region
  delete_contents_on_destroy = true
}

resource "google_bigquery_dataset_iam_member" "pipeline_editor" {
  for_each   = toset(["bronze", "silver", "gold"])
  dataset_id = google_bigquery_dataset.ds[each.value].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

# ---------------------------------------------------------------- Contenedor + Cloud Run Job
resource "google_artifact_registry_repository" "repo" {
  repository_id = "nantes-dechets"
  location      = var.region
  format        = "DOCKER"
}

resource "google_cloud_run_v2_job" "ingestion" {
  name     = "dechets-ingestion"
  location = var.region
  deletion_protection = false
  template {
    task_count = 1
    template {
      service_account = google_service_account.pipeline.email
      max_retries     = 1
      timeout         = "600s"
      containers {
        image = local.image
        env {
          name  = "BUCKET"
          value = google_storage_bucket.raw.name
        }
      }
    }
  }
  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------------- Orquestación
# Ya NO se usan Cloud Scheduler ni Scheduled Queries: el orquestador es Airflow
# (local con Docker en el POC; Cloud Composer en producción) y las transformaciones son dbt.
# Airflow lanza este Cloud Run Job (CloudRunExecuteJobOperator) o el script directamente.

# ---------------------------------------------------------------- Logs -> BigQuery (Log Router)
resource "google_logging_project_sink" "to_bq" {
  name                   = "dechets-logs-to-bq"
  destination            = "bigquery.googleapis.com/projects/${var.project_id}/datasets/${google_bigquery_dataset.ds["ops_logs"].dataset_id}"
  filter                 = "resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"${google_cloud_run_v2_job.ingestion.name}\""
  unique_writer_identity = true
  bigquery_options { use_partitioned_tables = true }
}

resource "google_bigquery_dataset_iam_member" "sink_writer" {
  dataset_id = google_bigquery_dataset.ds["ops_logs"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = google_logging_project_sink.to_bq.writer_identity
}

# ---------------------------------------------------------------- Alerta (log-based metric)
resource "google_logging_metric" "ingestion_errors" {
  name   = "dechets_ingestion_errors"
  filter = "resource.type=\"cloud_run_job\" AND jsonPayload.pipeline=\"nantes-dechets\" AND severity>=ERROR"
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}

resource "google_monitoring_notification_channel" "email" {
  count        = var.alert_email == "" ? 0 : 1
  display_name = "Data team"
  type         = "email"
  labels       = { email_address = var.alert_email }
}

resource "google_monitoring_alert_policy" "ingestion_failed" {
  display_name = "Ingesta déchets en error"
  combiner     = "OR"
  conditions {
    display_name = "errores > 0"
    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.ingestion_errors.name}\" AND resource.type=\"cloud_run_job\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
  notification_channels = google_monitoring_notification_channel.email[*].id
}
