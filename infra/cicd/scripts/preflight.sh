#!/usr/bin/env bash
# preflight.sh — verify local substrate is ready for a deploy test.
# Exits 0 on success, 1 on any failure.

set -euo pipefail
cd "$(dirname "$0")/../../.."

if [ -t 1 ]; then
  R=$'\033[31m'; G=$'\033[32m'; B=$'\033[34m'; X=$'\033[0m'
else
  R=; G=; B=; X=
fi
pass() { printf "%sPASS%s %s\n" "$G" "$X" "$*"; }
fail() { printf "%sFAIL%s %s\n" "$R" "$X" "$*" >&2; FAILED=1; }
info() { printf "%s ....%s %s\n" "$B" "$X" "$*"; }
FAILED=0

info "docker daemon"
if docker info >/dev/null 2>&1; then pass "docker reachable"
else fail "docker not reachable — start OrbStack/Docker"; fi

info "deploy-target containers"
for NAME in dev-app-server test-app-server prod-app-server; do
  if docker ps --format '{{.Names}}' | grep -qx "$NAME"; then pass "$NAME running"
  else fail "$NAME not running"; fi
done

info ".env file"
if [ -f infra/docker/.env ]; then pass "infra/docker/.env present"
else fail "missing — cp infra/docker/.env.example infra/docker/.env"; fi

info "Floci"
if curl -fsS --max-time 3 http://localhost:4566/_floci/health >/dev/null 2>&1; then
  pass "Floci healthy at localhost:4566"
else fail "Floci not reachable at localhost:4566"; fi

info "SSH key"
if [ -f infra/docker/keys/id_ed25519 ]; then pass "SSH private key present"
else fail "missing — run infra/docker/setup.sh"; fi

info "SSH to containers"
for PAIR in "dev 2222" "test 2223" "prod 2224"; do
  E=${PAIR% *}; P=${PAIR#* }
  if ssh -i infra/docker/keys/id_ed25519 \
       -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
       -o ConnectTimeout=3 -p "$P" deploy@localhost 'true' >/dev/null 2>&1; then
    pass "SSH $E (port $P)"
  else fail "SSH $E (port $P) — check container + key"; fi
done

info "deploy-config.json"
if [ -f .github/deploy-config.json ] && jq -e . .github/deploy-config.json >/dev/null 2>&1; then
  pass "deploy-config.json valid"
else fail "missing or invalid .github/deploy-config.json"; fi

info "act installed"
if command -v act >/dev/null; then pass "act $(act --version 2>/dev/null | head -1)"
else fail "act not installed"; fi

info "test wrapper"
if [ -f .github/workflows/_test-deploy.yml ]; then pass "_test-deploy.yml present"
else fail "missing .github/workflows/_test-deploy.yml"; fi

echo
if [ "$FAILED" -eq 0 ]; then
  printf "%s✅ preflight passed — ready to run act%s\n" "$G" "$X"; exit 0
else
  printf "%s❌ preflight failed — fix items above%s\n" "$R" "$X"; exit 1
fi
