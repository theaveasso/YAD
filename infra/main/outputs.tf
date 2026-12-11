output "yad_url" {
  value = "http://localhost:8080"
}

output "grafana_url" {
  value = "http://localhost:3000"
}

output "prometheus_url" {
  value = "http://localhost:9090"
}

output "grafana_password" {
  value     = random_password.grafana.result
  sensitive = true
}
