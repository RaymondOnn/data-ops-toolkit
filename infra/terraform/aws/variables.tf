variable "aws_region" {
    description = "AWS region for the emulator"
    type        = string
    default     = "ap-southeast-1"
}
# Similar to python function parameters

variable "environment" {
  description = "Environment name (local, dev, prod). Used to scope resource names and tags."
  type        = string

  validation {
    condition     = contains(["local", "dev", "prod"], var.environment)
    error_message = "environment must be one of: local, dev, prod."
  }
}

variable "bucket_names" {
  description = "Map of logical bucket keys to actual S3 bucket names. Keys must be stable identifiers."
  type        = map(string)

  # No defaults: an environment that forgets to pass this should fail loudly,
  # not silently create a bucket named "landing-zone" in the wrong account.
  validation {
    condition     = length(var.bucket_names) >= 1
    error_message = "At least one bucket must be specified."
  }
}

variable "secrets" {
  description = "Map of secret names to their values and optional descriptions."
  type = map(object({
    value       = string
    description = optional(string, "")
  }))

  # Secrets are sensitive. Marking the variable sensitive prevents values
  # from appearing in plan output and CI logs.
  sensitive = true
}

variable "log_retention_days" {
  description = "CloudWatch Logs retention in days."
  type        = number
  default     = 1

  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653], var.log_retention_days)
    error_message = "log_retention_days must be a value supported by CloudWatch Logs."
  }
}

variable "enable_log_stream" {
  description = "Whether to create an initial log stream. Usually unnecessary in prod (the writer creates it), but handy locally."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Additional tags to apply to every resource."
  type        = map(string)
  default     = {}
}

variable "app_name" {
  type        = string
  description = "App name. Used in role names, policy names, log groups."
}
