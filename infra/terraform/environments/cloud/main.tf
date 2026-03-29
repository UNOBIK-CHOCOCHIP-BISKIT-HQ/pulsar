terraform {
  required_version = ">= 1.5.0"
  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = ">= 2.24.0"
    }
    helm = {
      source  = "hashicorp/helm"
      version = ">= 2.12.0"
    }
  }
}

variable "kube_context" {
  type = string
}

variable "domain" {
  type = string
}

provider "kubernetes" {
  config_path    = pathexpand("~/.kube/config")
  config_context = var.kube_context
}

provider "helm" {
  kubernetes {
    config_path    = pathexpand("~/.kube/config")
    config_context = var.kube_context
  }
}

module "pulsar_capstone" {
  source = "../../modules/pulsar_lab"

  namespace    = "pulsar-capstone"
  release_name = "pulsar-capstone-cloud"
  chart_path   = "../../../helm/pulsar-capstone"
  values_file  = "../../../helm/pulsar-capstone/values-cloud.yaml"
}
