# =============================================================================
# AWS Core Module — S3, Secrets, IAM, CloudWatch
# =============================================================================
# This is where the reusable module is invoked. The module defines WHAT
# resources exist; this file (and terraform.tfvars) defines the VALUES.
#
# ⚠️  The module source path is relative to this directory:
#   environments/local/terraform/  →  ../../../modules/aws-core
# Adjust if you move directories.

module "ingestion" {
  source = "../../../terraform/aws"
  app_name    = "ingestion"
  environment = var.environment

  # Local bucket names. These are intentionally different from dev/prod
  # to make it obvious in the Floci console which environment you're in.
    bucket_names = {
      landing = "ingestion-landing-${var.environment}"
      archive = "ingestion-archive-${var.environment}"
      cas     = "ingestion-cas-${var.environment}"
      # artifacts is NOT here. It is a shared bucket, defined in artifacts.tf.
    }

  # Local secrets. The module uses for_each = var.secrets, so adding or
  # removing entries here automatically adjusts the number of secrets.
  #
  # ⚠️  SECRET VALUES ARE IN THIS FILE. For local development against
  # Floci, that's acceptable. For dev/prod, NEVER commit real secrets —
  # inject them via environment variables or a .tfvars file that is
  # gitignored.
  secrets = {
    "ingestion/database/clickhouse" = {
      value       = jsonencode({
        user     = var.clickhouse_user
        password = var.clickhouse_password
      })
      description = "Local ClickHouse credentials"
    }
    "local/s3/credentials" = {
      value       = jsonencode({
        key = var.aws_access_key,
        secret_key = var.aws_secret_key
      })
      description = "Static S3 credentials for local development"
    }
  }

  # Local logging: 1-day retention is fine for development. Dev/prod
  # will override this to 30 or 90 days.
  log_retention_days = 1
  enable_log_stream  = true # handy locally to see an initial stream

  tags = {
    Environment = var.environment
    Project     = "ingestion"
  }
}
