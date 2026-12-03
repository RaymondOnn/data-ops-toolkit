#!/usr/bin/env bash
# lib/load-env.sh — source from any script that needs env vars.
#
# Reads infra/docker/.env by default. Override with ENV_FILE=<path>.
# Uses "set -a" so sourced values are auto-exported (aws/act need them).
# Fails loudly if the file is missing — no silent empty-credential fallback.

ENV_FILE="${ENV_FILE:-infra/cicd/.env}"

if [ ! -f "$ENV_FILE" ]; then
  printf "❌ $ENV_FILE not found.\n" >&2
  printf "   Copy infra/docker/.env.example → $ENV_FILE and fill it in.\n" >&2
  exit 1
fi

# Guard against CRLF line endings (Windows editors). aws would
# otherwise see "test\r" and fail with a confusing auth error.
if grep -q $'\r' "$ENV_FILE" 2>/dev/null; then
  printf "❌ $ENV_FILE has CRLF line endings. Convert to LF:\n" >&2
  printf "   sed -i '' 's/\\r$//' %s\n" "$ENV_FILE" >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a
