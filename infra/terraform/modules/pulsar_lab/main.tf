resource "kubernetes_namespace" "capstone" {
  count = var.create_namespace ? 1 : 0

  metadata {
    name = var.namespace
    labels = {
      app = "pulsar-capstone"
    }
  }
}

resource "helm_release" "capstone" {
  name             = var.release_name
  namespace        = var.namespace
  create_namespace = false

  chart = var.chart_path

  values = [
    file(var.values_file)
  ]

  depends_on = [kubernetes_namespace.capstone]
}
