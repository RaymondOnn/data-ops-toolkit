# =============================================================================
# Local environment values
# =============================================================================
# This file is loaded automatically by `terraform apply` when it sits in
# the same directory as the configuration. It contains environment-specific
# values that should NOT be hardcoded in the module.
#
# ⚠️  For dev/prod, use a separate terraform.tfvars in their directories.
# NEVER commit secrets to terraform.tfvars for real AWS environments.

aws_region  = "ap-southeast-1"
environment = "local"
tags        = { Project = "ingestion" }

terraform_caller_arn = "arn:aws:iam::000000000000:user/local-developer"

github_org  = "your-github-user-or-org"
github_repo = "your-repo-name"


clickhouse_user     = "default"
clickhouse_password = "password"
aws_access_key      = "test"
aws_secret_key      = "test"
