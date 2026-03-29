variable "namespace" {
  type    = string
  default = "pulsar-capstone"
}

variable "release_name" {
  type    = string
  default = "pulsar-capstone"
}

variable "chart_path" {
  type = string
}

variable "values_file" {
  type = string
}

variable "create_namespace" {
  type    = bool
  default = true
}
