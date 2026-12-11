variable "aws_endpoint" {
  type        = string
  default     = null
  description = "S3 endpoint override for a local emulator such as Floci; null means real AWS."
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "yad_image" {
  type    = string
  default = "yad:dev"
}

variable "yad_image_id" {
  type        = string
  description = "Docker image ID of yad:dev; a new ID reloads the image into kind and rolls the pods."
}

variable "yad_groups" {
  type        = number
  description = "Number of YAD replica groups (3 pods each). No default: scripts/tofu.sh reads the current count from the state, make up starts at 2, make add-group adds one. A smaller number would delete groups that still own shards."

  validation {
    condition     = var.yad_groups >= 1 && var.yad_groups <= 12
    error_message = "yad_groups must be between 1 and 12 (there are 12 shards)."
  }
}

variable "grafana_admin_password" {
  type        = string
  sensitive   = true
  description = "Grafana admin password, from GRAFANA_ADMIN_PASSWORD in .env."

  validation {
    condition     = length(var.grafana_admin_password) >= 12
    error_message = "GRAFANA_ADMIN_PASSWORD in .env must be at least 12 characters."
  }
}

variable "snapshot_endpoint" {
  type        = string
  default     = "http://floci:4566"
  description = "S3 endpoint as the YAD pods see it (Floci on the kind network); empty means real AWS."
}

variable "snapshot_access_key_id" {
  type        = string
  sensitive   = true
  description = "S3 login for the YAD pods, from FLOCI_ACCESS_KEY_ID in .env."
}

variable "snapshot_secret_access_key" {
  type        = string
  sensitive   = true
  description = "S3 secret for the YAD pods, from FLOCI_SECRET_ACCESS_KEY in .env."
}

variable "yad_internal_token" {
  type        = string
  sensitive   = true
  description = "Shared secret for shard transfers between YAD groups, from YAD_INTERNAL_TOKEN in .env."
}
