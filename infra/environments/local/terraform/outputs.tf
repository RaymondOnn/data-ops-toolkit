output "apps" {
  description = "Per-app AWS resource outputs."
  value = {
    ingestion = {
      bucket_names   = module.ingestion.bucket_names
      bucket_arns    = module.ingestion.bucket_arns
      secret_arns    = module.ingestion.secret_arns
      app_role_arn   = module.ingestion.app_role_arn
      log_group_name = module.ingestion.log_group_name
    }
  }
}

output "terraform_execution_role_arn" {
  description = "ARN of the Terraform execution role (for STS assume_role)."
  value       = local.execution_role_arn
}
