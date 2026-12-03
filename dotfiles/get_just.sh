#!/usr/bin/env bash
# Wrapper script for get-just
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$DIR/bin/get-just" "$@"
