resource "helm_release" "monitoring" {
  name             = "monitoring"
  namespace        = "monitoring"
  create_namespace = true
  repository       = "https://prometheus-community.github.io/helm-charts"
  chart            = "kube-prometheus-stack"
  version          = "95.0.0"
  timeout          = 900
  values           = [file("${path.module}/monitoring-values.yaml")]
  depends_on       = [terraform_data.preload_monitoring_images]

  set_sensitive = [
    {
      name  = "grafana.adminPassword"
      value = var.grafana_admin_password
    }
  ]

  set = [
    {
      name  = "grafana.podAnnotations.yad/admin-password-sha256"
      value = sha256(var.grafana_admin_password)
    }
  ]
}
