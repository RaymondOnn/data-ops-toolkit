terraform {
    required_version = ">= 1.5.0"

    required_providers {
        aws = {
        source  = "hashicorp/aws"
        version = "~> 5.0"
        }
    }
}

# NOTE:
# Don't pin an exact provider version (5.31.0).
# Use the pessimistic constraint ~> 5.0 so patch releases are adopted automatically, but no breaking major version sneaks in.
# The exact version is locked in .terraform.lock.hcl, which you should commit for reproducibility.
