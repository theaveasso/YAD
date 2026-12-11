resource "kind_cluster" "yad" {
  name           = "yad"
  wait_for_ready = true

  kind_config {
    kind        = "Cluster"
    api_version = "kind.x-k8s.io/v1alpha4"

    node {
      role = "control-plane"

      extra_port_mappings {
        container_port = 30080
        host_port      = 8080
        listen_address = "127.0.0.1"
      }
      extra_port_mappings {
        container_port = 30300
        host_port      = 3000
        listen_address = "127.0.0.1"
      }
      extra_port_mappings {
        container_port = 30900
        host_port      = 9090
        listen_address = "127.0.0.1"
      }
    }

    node {
      role = "worker"
    }

    node {
      role = "worker"
    }
  }
}

resource "terraform_data" "floci_network" {
  triggers_replace = kind_cluster.yad.id

  provisioner "local-exec" {
    interpreter = ["bash", "-c"]
    command     = "docker network connect kind floci 2>/dev/null || true"
  }
}

resource "terraform_data" "load_image" {
  triggers_replace = [kind_cluster.yad.id, var.yad_image_id]

  provisioner "local-exec" {
    interpreter = ["bash", "-c"]
    command     = "kind load docker-image ${var.yad_image} --name ${kind_cluster.yad.name}"
  }
}

resource "terraform_data" "preload_monitoring_images" {
  triggers_replace = [kind_cluster.yad.id, filesha256("${path.module}/monitoring-images.txt")]

  provisioner "local-exec" {
    interpreter = ["bash", "-c"]
    command     = "bash ../../scripts/preload-images.sh ${kind_cluster.yad.name} monitoring-images.txt"
  }
}
