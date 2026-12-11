resource "random_password" "grafana" {
  length  = 20
  special = false
}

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
      value = random_password.grafana.result
    }
  ]
}
