variable "aws_region" {
  type    = string
  default = "eu-west-1"
}

variable "service_name" {
  type    = string
  default = "netpulse"
}

variable "container_image" {
  type = string
}

variable "execution_role_arn" {
  type = string
}

variable "redis_endpoint" {
  type = string
}

variable "postgres_dsn_secret_arn" {
  type = string
}

variable "task_cpu" {
  type    = string
  default = "1024"
}

variable "task_memory" {
  type    = string
  default = "2048"
}
