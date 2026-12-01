variable "project_id" {
  type = string
}

variable "region" {
  type    = string
  default = "europe-west9" # Paris
}

variable "alert_email" {
  type    = string
  default = ""
}

output "bucket" {
  value = google_storage_bucket.raw.name
}

output "image" {
  value = local.image
}
