# GitHub Actions OIDC trust + deployer role.
# One per environment. The trust policy differs per env via the "sub" claim.
#
# The thumbprint is the GitHub OIDC root cert, stable since 2023.
# If GitHub rotates it, AWS will reject the provider and terraform apply
# fails with an explicit error. Update the value then.

resource "aws_iam_openid_connect_provider" "github" {
  url             = "https://token.actions.githubusercontent.com"
  client_id_list  = ["sts.amazonaws.com"]
  thumbprint_list = ["6938fd4d98bab03faadb97b34396831e3780aea1"]
}

resource "aws_iam_role" "github_deployer" {
  name = "github-deployer-${var.environment}-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = aws_iam_openid_connect_provider.github.arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          "token.actions.githubusercontent.com:sub" = "repo:${var.github_org}/${var.github_repo}:environment:${var.environment}"
        }
      }
    }]
  })

  tags = merge(
    { Environment = var.environment, ManagedBy = "terraform", Purpose = "cicd" },
    var.tags
  )
}

resource "aws_iam_policy" "github_deployer_artifacts" {
  name = "github-deployer-${var.environment}-artifacts-policy"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "s3:PutObject",
        "s3:GetObject",
        "s3:DeleteObject",
        "s3:ListBucket",
      ]
      Resource = [
        aws_s3_bucket.artifacts.arn,
        "${aws_s3_bucket.artifacts.arn}/*",
      ]
    }]
  })
}

resource "aws_iam_role_policy_attachment" "github_deployer_artifacts" {
  role       = aws_iam_role.github_deployer.name
  policy_arn = aws_iam_policy.github_deployer_artifacts.arn
}
