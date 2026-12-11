terraform {
  backend "s3" {
    bucket = "yad-tofu-state"
    key    = "main.tfstate"
    region = "us-east-1"
  }
}
