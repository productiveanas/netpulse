terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

resource "aws_cloudwatch_log_group" "netpulse" {
  name              = "/ecs/${var.service_name}"
  retention_in_days = 14
}

resource "aws_ecs_cluster" "netpulse" {
  name = "${var.service_name}-cluster"
  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

resource "aws_ecs_task_definition" "netpulse" {
  family                   = var.service_name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.task_cpu
  memory                   = var.task_memory
  execution_role_arn       = var.execution_role_arn

  container_definitions = jsonencode([
    {
      name      = "netpulse"
      image     = var.container_image
      essential = true
      portMappings = [
        { containerPort = 8080, protocol = "tcp" },
        { containerPort = 9090, protocol = "tcp" }
      ]
      environment = [
        { name = "WORKERS", value = "8" },
        { name = "QUEUE_CAPACITY", value = "2048" },
        { name = "BATCH_SIZE", value = "64" },
        { name = "REDIS_ADDR", value = var.redis_endpoint }
      ]
      secrets = [
        { name = "POSTGRES_DSN", valueFrom = var.postgres_dsn_secret_arn }
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.netpulse.name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "ecs"
        }
      }
      healthCheck = {
        command     = ["CMD-SHELL", "wget -qO- http://127.0.0.1:8080/healthz || exit 1"]
        interval    = 15
        timeout     = 3
        retries     = 3
        startPeriod = 10
      }
    }
  ])
}
