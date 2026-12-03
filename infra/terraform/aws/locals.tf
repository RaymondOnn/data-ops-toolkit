locals {
  # All names are scoped by environment. This prevents collisions when
  # two environments share the same AWS account (IAM names are unique per account).
  name_prefix = "${var.app_name}-${var.environment}"

  # Common tags merged with caller-supplied tags. merge() is the idiomatic
  # Terraform way to compose maps without writing out every key.
  common_tags = merge(
    {
      Environment = var.environment
      ManagedBy   = "terraform"
      Project     = "${var.app_name}"
    },
    var.tags
  )

  role_name   = "${local.name_prefix}-worker-role"
  policy_name = "${local.name_prefix}-policy"
  log_group   = "/${var.app_name}/${var.environment}/orchestrator"
}



# NOTE:
# locals are private to the module. Similar to variables set within the functions are onyl applicable within the function
# The root module (the environment folder) cannot read local.name_prefix.
# If the environment needs a computed value, it must be exposed as an output.
# Never turn a local into an implicit interface.
