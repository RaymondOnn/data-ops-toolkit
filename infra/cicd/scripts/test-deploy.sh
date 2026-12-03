#!/usr/bin/env bash
# run-act-deploy.sh — invoke _test-deploy.yml under act.
# Usage: ./run-act-deploy.sh [env]

set -euo pipefail
cd "$(dirname "$0")/../../.."

# shellcheck source=lib/load-env.sh
source infra/cicd/scripts/lib/load-env.sh

ENV="${1:-dev}"
PRIVATE_KEY=$(awk '{printf "%s\\n", $0}' infra/cicd/ssh/keys/id_ed25519)

# The runner (act container) reaches Floci on host.docker.internal, not
# localhost. Override the .env value for the workflow's *vars* only.
ACT_S3_ENDPOINT="http://host.docker.internal:4566"

exec act workflow_dispatch \
  -W .github/workflows/_test-deploy.yml \
  --input environment="$ENV" \
  --secret "SSH_PRIVATE_KEY=$PRIVATE_KEY" \
  --secret "SSH_USER=deploy" \
  --secret "AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID" \
  --secret "AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY" \
  --var "S3_ENDPOINT_URL=$ACT_S3_ENDPOINT" \
  --var "S3_BUCKET=$S3_BUCKET"
