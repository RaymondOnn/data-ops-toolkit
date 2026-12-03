output "bucket_arns" {
  description = "Map of logical bucket keys to ARNs."
  value       = { for k, b in aws_s3_bucket.this : k => b.arn }
}

output "bucket_names" {
  description = "Map of logical bucket keys to actual bucket names."
  value       = { for k, b in aws_s3_bucket.this : k => b.bucket }
}

output "secret_arns" {
  description = "Map of secret names to ARNs."
  value       = { for k, s in aws_secretsmanager_secret.this : k => s.arn }
  # ARNs themselves are not sensitive, so no sensitive = true here.
  # The secret VALUES never leave the module via outputs.
}

output "app_role_arn" {
  description = "ARN of the app worker role."
  value       = aws_iam_role.this.arn
}

output "log_group_name" {
  description = "Name of the orchestrator log group."
  value       = aws_cloudwatch_log_group.orchestrator.name
}
