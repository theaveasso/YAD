variable "aws_endpoint" {
  type        = string
  default     = null
  description = "S3 endpoint override for a local emulator such as Floci; null means real AWS."
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

locals {
  emulated_aws = var.aws_endpoint != null
}

provider "aws" {
  region                      = var.aws_region
  skip_credentials_validation = local.emulated_aws
  skip_requesting_account_id  = local.emulated_aws
  skip_metadata_api_check     = local.emulated_aws
  s3_use_path_style           = local.emulated_aws

  endpoints {
    s3 = var.aws_endpoint
  }
}

resource "aws_s3_bucket" "tofu_state" {
  bucket        = "yad-tofu-state"
  force_destroy = true
}
