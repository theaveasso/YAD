output "yad_url" {
  value = "http://localhost:8080"
}

output "grafana_url" {
  value = "http://localhost:3000"
}

output "prometheus_url" {
  value = "http://localhost:9090"
}

output "yad_groups" {
  value = var.yad_groups
}

output "yad_image_id" {
  value = var.yad_image_id
}
