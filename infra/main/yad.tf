resource "helm_release" "yad" {
  name      = "yad"
  namespace = "default"
  chart     = "${path.module}/../../deploy/helm/yad"
  timeout   = 300

  set = [
    {
      name  = "image.id"
      value = var.yad_image_id
    }
  ]

  depends_on = [helm_release.monitoring, terraform_data.load_image]
}
