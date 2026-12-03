#!/bin/bash
set -euo pipefail

CALLER_USER="terraform-deployer"
ROLE_NAME="ingestion-local-terraform-execution-role"
CRED_DIR="/app/data/bootstrap"
mkdir -p "$CRED_DIR"

# Caller user
if ! aws iam get-user --user-name "$CALLER_USER" >/dev/null 2>&1; then
  aws iam create-user --user-name "$CALLER_USER" >/dev/null
fi

# Access key (only once; persist to volume)
if [ ! -f "$CRED_DIR/caller-key.json" ]; then
  if aws iam list-access-keys --user-name "$CALLER_USER" \
       --query 'AccessKeyMetadata[?Status==`Active`].AccessKeyId' \
       --output text | grep -q .; then
    echo "ERROR: access key exists but credentials file is missing." >&2
    echo "Delete the existing key and re-run, or restore from backup." >&2
    exit 1
  fi
  aws iam create-access-key --user-name "$CALLER_USER" \
    --query 'AccessKey.{AccessKeyId:AccessKeyId,SecretAccessKey:SecretAccessKey}' \
    --output json > "$CRED_DIR/caller-key.json"
  chmod 600 "$CRED_DIR/caller-key.json"
  echo "Credentials written to $CRED_DIR/caller-key.json"
fi

# Execution role
TRUST_POLICY="{
  \"Version\": \"2012-10-17\",
  \"Statement\": [{
    \"Effect\": \"Allow\",
    \"Principal\": {
      \"AWS\": [
        \"arn:aws:iam::000000000000:user/${CALLER_USER}\",
        \"arn:aws:iam::000000000000:root\"
      ]
    },
    \"Action\": \"sts:AssumeRole\"
  }]
}"

if ! aws iam get-role --role-name "$ROLE_NAME" >/dev/null 2>&1; then
  aws iam create-role --role-name "$ROLE_NAME" \
    --assume-role-policy-document "$TRUST_POLICY" >/dev/null
else
  aws iam update-assume-role-policy --role-name "$ROLE_NAME" \
    --policy-document "$TRUST_POLICY" >/dev/null
fi

aws iam put-user-policy --user-name "$CALLER_USER" \
  --policy-name allow-assume-terraform-execution-policy \
  --policy-document "{
    \"Version\": \"2012-10-17\",
    \"Statement\": [{
      \"Effect\": \"Allow\",
      \"Action\": \"sts:AssumeRole\",
      \"Resource\": \"arn:aws:iam::000000000000:role/${ROLE_NAME}\"
    }]
  }" >/dev/null

aws iam put-role-policy --role-name "$ROLE_NAME" \
  --policy-name terraform-execution-policy \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [
      { "Effect": "Allow", "Action": "s3:*", "Resource": "*" },
      { "Effect": "Allow", "Action": "secretsmanager:*", "Resource": "*" },
      { "Effect": "Allow", "Action": "iam:*", "Resource": "*" },
      { "Effect": "Allow", "Action": "logs:*", "Resource": "*" },
      { "Effect": "Allow", "Action": "sts:AssumeRole", "Resource": "*" }
    ]
  }' >/dev/null

touch "$CRED_DIR/.done"
echo "Bootstrap complete."
