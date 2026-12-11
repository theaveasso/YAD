variable "floci_endpoint" {
  type    = string
  default = "http://localhost:4566"
}

variable "yad_image" {
  type    = string
  default = "yad:dev"
}

variable "yad_image_id" {
  type        = string
  description = "Docker image ID of yad:dev; a new ID reloads the image into kind and rolls the pods."
}
