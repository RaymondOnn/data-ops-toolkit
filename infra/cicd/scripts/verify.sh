#!/usr/bin/env bash
# verify.sh — confirm a deploy landed correctly on a container.
# Usage: ./verify.sh <env> <app> <hash>
#   env:  dev | test | prod
#   app:  app name
#   hash: artifact hash

set -euo pipefail
cd "$(dirname "$0")/../../.."

ENV="${1:?usage: verify.sh <env> <app> <hash>}"
APP="${2:?usage: verify.sh <env> <app> <hash>}"
HASH="${3:?usage: verify.sh <env> <app> <hash>}"

case "$ENV" in
  dev)  C="dev-app-server"  ;;
  test) C="test-app-server" ;;
  prod) C="prod-app-server" ;;
  *)    echo "❌ unknown env: $ENV (dev|test|prod)" >&2; exit 1 ;;
esac

if [ -t 1 ]; then G=$'\033[32m'; R=$'\033[31m'; X=$'\033[0m'; else G=; R=; X=; fi
pass() { printf "%sPASS%s %s\n" "$G" "$X" "$*"; }
fail() { printf "%sFAIL%s %s\n" "$R" "$X" "$*" >&2; FAILED=1; }
FAILED=0

VERSION_DIR="/opt/deploy/$APP/versions/${APP}_${HASH}"

# 1. Version folder exists
if docker exec "$C" test -d "$VERSION_DIR" 2>/dev/null; then pass "version folder: $VERSION_DIR"
else fail "version folder missing: $VERSION_DIR"; fi

# 2. Live symlink resolves to it
LIVE=$(docker exec "$C" readlink -f "/opt/deploy/$APP/live" 2>/dev/null || echo "")
if [ "$LIVE" = "$VERSION_DIR" ]; then pass "live → $VERSION_DIR"
else fail "live points at '$LIVE', expected '$VERSION_DIR'"; fi

# 3. Manifest valid + correct fields
MANIFEST=$(docker exec "$C" cat "/opt/deploy/$APP/live/release_manifest.json" 2>/dev/null || echo "")
if [ -z "$MANIFEST" ]; then
  fail "manifest missing"
elif ! echo "$MANIFEST" | jq -e . >/dev/null 2>&1; then
  fail "manifest is not valid JSON"
else
  A=$(echo "$MANIFEST" | jq -r '.app'); V=$(echo "$MANIFEST" | jq -r '.version')
  if [ "$A" = "$APP" ] && [ "$V" = "$HASH" ]; then pass "manifest: app=$A version=$V"
  else fail "manifest mismatch: app=$A version=$V"; fi
fi

# 4. PEX files present
for F in "$APP.pex" "deps.pex"; do
  if docker exec "$C" test -f "/opt/deploy/$APP/live/$F" 2>/dev/null; then pass "file: $F"
  else fail "file missing: $F"; fi
done

echo
if [ "$FAILED" -eq 0 ]; then
  printf "%s✅ deploy verified on %s (%s@%s)%s\n" "$G" "$C" "$APP" "$HASH" "$X"; exit 0
else
  printf "%s❌ deploy verification failed on %s%s\n" "$R" "$C" "$X"; exit 1
fi
