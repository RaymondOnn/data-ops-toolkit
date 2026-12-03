
resource "aws_s3_bucket" "this" {
  # for_each is keyed by the MAP KEYS in var.bucket_names
  # (e.g. "landing", "archive", "cas"), NOT by the bucket names themselves.
  #
  # ⚠️  THE for_each TRAP:
  # Changing a KEY (e.g. "landing" → "primary") makes Terraform destroy
  # the old resource and create a new one. Keys are the resource's identity
  # in state; values are just attributes that can be updated in-place.
  # Keep keys stable, human-meaningful, and environment-agnostic.
  # Reference each.value for the bucket name, so changing that value
  # is an in-place update — not a replacement.
  for_each = var.bucket_names

  bucket = each.value
  tags   = local.common_tags
}

resource "aws_s3_bucket_public_access_block" "this" {
  # Iterate over var.bucket_names directly, NOT over aws_s3_bucket.this.
  #
  # ⚠️  THE FOR_EACH RESOURCE-MAP TRAP:
  # `for_each = aws_s3_bucket.this` keys the access block by the same
  # internal keys Terraform generates. That works today, but it couples
  # this resource's identity to another resource's internal map. If the
  # dependency's key set changes, this resource is silently destroyed
  # and recreated. Iterating over the INPUT variable keeps identity
  # rooted in the contract, not in another resource's implementation.
  for_each = var.bucket_names

  bucket                  = aws_s3_bucket.this[each.key].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_cors_configuration" "landing" {
  # Assumes the caller provides a "landing" key in bucket_names.
  # Apps that don't need CORS on their landing bucket should not
  # provide that key, or override this resource.
  bucket = aws_s3_bucket.this["landing"].id

  cors_rule {
    allowed_headers = ["*"]
    allowed_methods = ["GET", "PUT", "POST", "DELETE"]
    allowed_origins = ["*"]
  }
}
