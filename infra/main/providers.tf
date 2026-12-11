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

provider "helm" {
  kubernetes = {
    host                   = kind_cluster.yad.endpoint
    client_certificate     = kind_cluster.yad.client_certificate
    client_key             = kind_cluster.yad.client_key
    cluster_ca_certificate = kind_cluster.yad.cluster_ca_certificate
  }
}
