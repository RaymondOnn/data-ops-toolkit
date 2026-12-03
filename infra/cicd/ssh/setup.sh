#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

if [ ! -f keys/id_ed25519 ]; then
  mkdir -p keys
  ssh-keygen -t ed25519 -f keys/id_ed25519 -N "" -C "deploy-bootstrap"
  chmod 600 keys/id_ed25519
  echo "✅ Created keys/id_ed25519"
else
  echo "ℹ️  keys/id_ed25519 exists"
fi
