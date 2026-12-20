output "ecs_cluster_name" {
  value = aws_ecs_cluster.netpulse.name
}

output "task_definition_arn" {
  value = aws_ecs_task_definition.netpulse.arn
}

output "log_group_name" {
  value = aws_cloudwatch_log_group.netpulse.name
}
