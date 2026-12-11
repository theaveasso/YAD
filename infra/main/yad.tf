resource "helm_release" "yad" {
  name      = "yad"
  namespace = "default"
  chart     = "${path.module}/../../deploy/helm/yad"
  timeout   = 300

  set = [
    {
      name  = "image.id"
      value = var.yad_image_id
    },
    {
      name  = "groups"
      value = var.yad_groups
    },
    {
      name  = "s3.bucket"
      value = aws_s3_bucket.snapshots.bucket
    },
    {
      name  = "s3.endpoint"
      value = var.snapshot_endpoint
    },
    {
      name  = "s3.region"
      value = var.aws_region
    }
  ]

  set_sensitive = [
    {
      name  = "s3.accessKeyId"
      value = var.snapshot_access_key_id
    },
    {
      name  = "s3.secretAccessKey"
      value = var.snapshot_secret_access_key
    },
    {
      name  = "internalToken"
      value = var.yad_internal_token
    }
  ]

  depends_on = [helm_release.monitoring, terraform_data.load_image, terraform_data.floci_network]
}
