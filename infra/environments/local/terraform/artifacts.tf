# CI/CD artifacts bucket.
# One per environment. Shared by all apps.
# Layout inside the bucket: s3://artifacts/<app>/<artifact_hash>/...

resource "aws_s3_bucket" "artifacts" {
  bucket = "artifacts"

  tags = merge(
    {
      Environment = var.environment
      ManagedBy   = "terraform"
      Purpose     = "cicd-artifacts"
    },
    var.tags
  )
}

resource "aws_s3_bucket_versioning" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket                  = aws_s3_bucket.artifacts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Belt-and-braces backstop to the workflow's GC step. If the workflow
# misses a release, S3 removes it after 90 days.
resource "aws_s3_bucket_lifecycle_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id
  rule {
    id     = "expire-artifacts"
    status = "Enabled"
    filter {}
    expiration { days = 90 }
    noncurrent_version_expiration { noncurrent_days = 7 }
  }
}
