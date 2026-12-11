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

provider "helm" {
  kubernetes = {
    host                   = kind_cluster.yad.endpoint
    client_certificate     = kind_cluster.yad.client_certificate
    client_key             = kind_cluster.yad.client_key
    cluster_ca_certificate = kind_cluster.yad.cluster_ca_certificate
  }
}
