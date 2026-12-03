variable "aws_region" {
  description = "AWS region for Floci. Any region works with Floci."
  type        = string
  default     = "ap-southeast-1"
}

variable "environment" {
  description = "Environment name. Must be 'local' for this directory."
  type        = string
  default     = "local"

  validation {
    condition     = var.environment == "local"
    error_message = "This directory is for the local environment only."
  }
}

variable "terraform_caller_arn" {
  description = "ARN of the identity that will assume the Terraform execution role. For Floci, any valid ARN works because trust enforcement is permissive by default."
  type        = string
  default     = "arn:aws:iam::000000000000:user/local-developer"
}

variable "floci_endpoint" {
  description = "Floci endpoint. Defaults to localhost for host execution; set to http://floci:4566 inside the compose network."
  type        = string
  default     = "http://localhost:4566"
}

variable "github_org" {
  type        = string
  description = "GitHub org or user that owns the repo"
}

variable "github_repo" {
  type        = string
  description = "GitHub repository name"
}

variable "tags" {
  type        = map(string)
  description = "Common tags applied to all resources"
  default     = {}
}

variable "clickhouse_user" {
  type      = string
  default   = "default"
  sensitive = false
}

variable "clickhouse_password" {
  type      = string
  sensitive = true
}

variable "aws_access_key" {
  type      = string
  sensitive = true
}

variable "aws_secret_key" {
  type      = string
  sensitive = true
}
