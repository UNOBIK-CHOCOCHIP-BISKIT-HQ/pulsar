# Terraform Profiles (Local + Cloud)

This directory provides reproducible infra profiles for capstone evaluation.

- `environments/local`: deploys into a local Kubernetes context (for example, `kind`/`minikube`).
- `environments/cloud`: deploys into a cloud Kubernetes context (EKS/GKE/AKS style) with stricter defaults.
- `modules/pulsar_lab`: reusable module for deploying capstone workloads and runtime settings.

## Local profile

```bash
cd infra/terraform/environments/local
terraform init
terraform plan -var="kube_context=kind-pulsar-lab"
terraform apply -var="kube_context=kind-pulsar-lab"
```

## Cloud profile

```bash
cd infra/terraform/environments/cloud
terraform init
terraform plan -var="kube_context=<cloud-context>" -var="domain=example.internal"
terraform apply -var="kube_context=<cloud-context>" -var="domain=example.internal"
```
