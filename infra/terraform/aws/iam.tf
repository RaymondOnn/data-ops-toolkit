data "aws_partition" "current" {}  # aws | aws-gov | aws-cn
data "aws_caller_identity" "current" {}  # returns the account id i.e. 000000000000 (Floci)

resource "aws_iam_role" "this" {
  name = local.role_name

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          AWS = "arn:${data.aws_partition.current.partition}:iam::${data.aws_caller_identity.current.account_id}:root"
        }
      }
    ]
  })

  tags = local.common_tags
}

resource "aws_iam_policy" "this" {
  name        = local.policy_name
  description = "Permissions for the ingestion worker"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Effect = "Allow"

        # S3 bucket ARN and object ARN are two different scopes.
        # A single bucket ARN does NOT grant object-level access.
        Resource = flatten([
          for b in aws_s3_bucket.this : [b.arn, "${b.arn}/*"]
        ])
      },
      {
        Action = ["secretsmanager:GetSecretValue"]
        Effect = "Allow"

        # ⚠️  THE HARDCODED-REFERENCE TRAP:
        # Never write aws_secretsmanager_secret.clickhouse.arn when the
        # resource uses for_each. That resource address doesn't exist —
        # it's aws_secretsmanager_secret.this["ingestion/database/clickhouse"].
        # Iterating over the map keeps this policy in sync automatically
        # as secrets are added or removed per environment.
        Resource = [for s in aws_secretsmanager_secret.this : s.arn]
      },
      {
        Action = [
          "logs:CreateLogStream",
          "logs:PutLogEvents",
          "logs:DescribeLogStreams",
        ]
        Effect   = "Allow"
        Resource = "${aws_cloudwatch_log_group.orchestrator.arn}:*"
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "this" {
  role       = aws_iam_role.this.name
  policy_arn = aws_iam_policy.this.arn
}
