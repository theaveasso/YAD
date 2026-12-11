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

variable "grafana_admin_password" {
  type        = string
  sensitive   = true
  description = "Grafana admin password, from GRAFANA_ADMIN_PASSWORD in .env."

  validation {
    condition     = length(var.grafana_admin_password) >= 12
    error_message = "GRAFANA_ADMIN_PASSWORD in .env must be at least 12 characters."
  }
}
