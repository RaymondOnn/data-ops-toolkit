#!/usr/bin/env bash
# run_tests.sh — end-to-end verification of the local deploy substrate.
# Exits 0 if every step passes, non-zero on the first failure.

set -euo pipefail
trap 'printf "\n❌ Failed at line %s\n" "$LINENO" >&2' ERR

# ── Resolve repo root (works when invoked from anywhere) ──────────
# ROOT=$(cd "$(dirname "$0")" && pwd -P)
ROOT=$(pwd -P)
echo $ROOT
cd "$ROOT"

# ── Logging helpers ───────────────────────────────────────────────
if [ -t 1 ]; then
  G=$'\033[32m'; R=$'\033[31m'; B=$'\033[34m'; X=$'\033[0m'
else
  G=; R=; B=; X=
fi
step() { printf "\n%s▶ %s%s\n" "$B" "$*" "$X"; }
pass() { printf "%s✅ %s%s\n" "$G" "$*" "$X"; }

# ── 0. Containers ─────────────────────────────────────────────────
step "0. Starting containers"
docker compose -f ./infra/environments/local/local.docker-compose.yaml up -d --wait floci floci-ui clickhouse
docker compose -f ./infra/cicd/docker/targets.docker-compose.yaml up -d
trap 'docker compose -f infra/cicd/docker/targets.docker-compose.yaml down || true;
      docker compose -f infra/environments/local/local.docker-compose.yaml down || true' EXIT
pass "Containers up"

# ── Load env (AWS creds, bucket name, endpoint) ───────────────────
step "Loading environment"
# shellcheck source=infra/cicd/scripts/lib/load-env.sh
source infra/cicd/scripts/lib/load-env.sh
aws() { command aws --endpoint-url "$S3_ENDPOINT_URL" --region "$AWS_DEFAULT_REGION" "$@"; }
pass "Env loaded (endpoint: $S3_ENDPOINT_URL)"

# ── 1. Terraform env: init + validate + apply ────────────────────
step "1. Terraform apply (environment)"
(
  cd infra/environments/local/terraform
  rm -f tfplan
  terraform init -input=false -no-color
  terraform validate -no-color
  terraform plan -input=false -no-color -out=tfplan
  terraform apply -input=false -no-color -auto-approve tfplan
)
pass "Terraform applied"

# ── 2. Verify buckets ─────────────────────────────────────────────
step "2. Verifying S3 buckets"
EXPECTED_BUCKETS=(
  "artifacts"
  "ingestion-landing-local"
  "ingestion-archive-local"
  "ingestion-cas-local"
)
BUCKETS=$(aws s3 ls | awk '{print $3}')
for B in "${EXPECTED_BUCKETS[@]}"; do
  echo "$BUCKETS" | grep -qx "$B" \
    && pass "  bucket: $B" \
    || { printf "%s❌ missing bucket: %s%s\n" "$R" "$B" "$X" >&2; exit 1; }
done

# ── 3. Verify IAM roles ───────────────────────────────────────────
step "3. Verifying IAM roles"
EXPECTED_ROLES=(
  "github-deployer-local-role"
  "ingestion-local-worker-role"
)
for R_ in "${EXPECTED_ROLES[@]}"; do
  if aws iam get-role --role-name "$R_" >/dev/null 2>&1; then
    pass "  role: $R_"
  else
    printf "%s❌ missing role: %s%s\n" "$R" "$R_" "$X" >&2
    exit 1
  fi
done

# ── 4. Seed + deploy + verify ─────────────────────────────────────
step "4. Seeding artifact"
bash ./infra/cicd/scripts/seed.sh

step "5. Running deploy via act"
bash ./infra/cicd/scripts/test-deploy.sh dev

step "6. Verifying deploy"
bash ./infra/cicd/scripts/verify.sh dev ingestion abc123

printf "\n%s🎉 All checks passed%s\n" "$G" "$X"
