terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # For local development, the default local backend is fine.
  # Terraform stores state in terraform.tfstate in this directory.
  # ⚠️  Do NOT commit terraform.tfstate — add it to .gitignore.
  # In dev/prod, replace this with an S3 backend pointing to real AWS.
  backend "local" {}
}

provider "aws" {
  region = var.aws_region

  # Floci requires dummy credentials because the AWS provider refuses to
  # initialize without some credential source. Floci itself does not
  # validate them (unless you explicitly enable auth checks).
  # Reference: https://floci.io/floci/getting-started/terraform/
#   access_key = "test"
#   secret_key = "test"

  # These three flags disable checks that assume real AWS infrastructure:
  #
  # skip_credentials_validation:
  #   Stops the provider from calling STS GetCallerIdentity at init time.
  #   Floci has STS, but the default validation would fail before STS is ready.
  #   Source: https://floci.io/floci/getting-started/terraform/
  #
  # skip_metadata_api_check:
  #   Stops the provider from querying the EC2 instance metadata endpoint
  #   (169.254.169.254), which does not exist on a local machine and
  #   causes timeouts.
  #
  # skip_requesting_account_id:
  #   Stops IAM/STS account-ID lookups that are unnecessary for Floci.
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  # S3 must use path-style addressing (localhost:4566/bucket-name) because
  # virtual-hosted style (bucket-name.localhost:4566) cannot be resolved
  # by DNS on a local machine.
  # Source: https://zenn.dev/midoki/articles/floci-how-mdk
  s3_use_path_style = true

  # Every AWS service used by Terraform must be pointed at Floci.
  # If a service is omitted, Terraform will try to reach real AWS and fail.
  # Source: https://floci.io/floci/getting-started/terraform/
  endpoints {
    s3             = var.floci_endpoint
    secretsmanager = var.floci_endpoint
    iam            = var.floci_endpoint
    sts            = var.floci_endpoint
    logs           = var.floci_endpoint
  }

  # ⚠️  STS ASSUME_ROLE BLOCK — SEE NOTE BELOW
  # For local development against Floci, you can either use the dummy
  # credentials above OR exercise the assume_role pattern. If you want
  # to practice the same security pattern used in dev/prod, uncomment:
  assume_role {
    role_arn     = local.execution_role_arn
    session_name = "terraform-${var.environment}"
  }
  #
  # ⚠️  CHICKEN-AND-EGG: The role must exist before the provider can assume it.
  # On a brand-new Floci instance, the role doesn't exist yet. The standard
  # solution is a one-time bootstrap (see terraform-execution-role.tf below).
  # After the role is created, switch to assume_role and remove the dummy keys.
}

# NOTE:
# The endpoints block is the only thing that makes this configuration "local."
# The module code is identical across environments — only the provider block changes.

locals {
  name_prefix = "ingestion-${var.environment}"

  # Names for the Terraform execution role (environment bootstrap concern).
  execution_role_name = "${local.name_prefix}-terraform-execution-role"

  # Tags for environment-level resources. Duplicated from the module's
  # common_tags on purpose — locals do not cross module boundaries.
  env_tags = {
    Environment = var.environment
    ManagedBy   = "terraform"
    Purpose     = "environment-bootstrap"
  }

  execution_role_arn = "arn:aws:iam::000000000000:role/${local.execution_role_name}"
}
