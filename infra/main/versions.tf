terraform {
  required_version = ">= 1.13.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.75.0"
    }
    helm = {
      source  = "hashicorp/helm"
      version = "3.3.0"
    }
    kind = {
      source  = "tehcyx/kind"
      version = "0.13.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}
