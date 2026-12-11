variable "floci_endpoint" {
  type    = string
  default = "http://localhost:4566"
}

provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
  s3_use_path_style           = true

  endpoints {
    s3 = var.floci_endpoint
  }
}

resource "aws_s3_bucket" "tofu_state" {
  bucket        = "yad-tofu-state"
  force_destroy = true
}
