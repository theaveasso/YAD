resource "terraform_data" "preload_chaos_images" {
  triggers_replace = [kind_cluster.yad.id, filesha256("${path.module}/chaos-images.txt")]

  provisioner "local-exec" {
    interpreter = ["bash", "-c"]
    command     = "bash ../../scripts/preload-images.sh ${kind_cluster.yad.name} chaos-images.txt"
  }
}

resource "helm_release" "chaos_mesh" {
  name             = "chaos-mesh"
  namespace        = "chaos-mesh"
  create_namespace = true
  repository       = "https://charts.chaos-mesh.org"
  chart            = "chaos-mesh"
  version          = "2.8.9"
  timeout          = 600
  values           = [file("${path.module}/chaos-values.yaml")]
  depends_on       = [terraform_data.preload_chaos_images]
}
