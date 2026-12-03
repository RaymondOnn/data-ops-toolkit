#!/usr/bin/env bash
# seed.sh — upload a fake artifact to Floci for deploy testing.
# Usage: ./seed.sh [app] [hash]
#   app:  default "ingestion"
#   hash: default "abc123"

set -euo pipefail
cd "$(dirname "$0")/../../.."

trap 'printf "❌ seed.sh failed at line %s\n" "$LINENO" >&2' ERR

# shellcheck source=lib/load-env.sh
source infra/cicd/scripts/lib/load-env.sh

if ! command -v aws >/dev/null 2>&1; then
  printf "❌ aws CLI not found. Install: brew install awscli\n" >&2
  exit 1
fi

APP="${1:-ingestion}"
HASH="${2:-abc123}"

printf "→ endpoint: %s\n" "$S3_ENDPOINT_URL"
printf "→ bucket:   %s\n" "$S3_BUCKET"
printf "→ target:   s3://%s/%s/%s/\n\n" "$S3_BUCKET" "$APP" "$HASH"

# Verify the bucket exists before uploading. "artifacts" may not have been
# created by Floci's init script.
if ! aws s3 ls "s3://$S3_BUCKET" --endpoint-url "$S3_ENDPOINT_URL" >/dev/null 2>&1; then
  printf "❌ Bucket '%s' does not exist at %s.\n" "$S3_BUCKET" "$S3_ENDPOINT_URL" >&2
  printf "   Create it:  aws s3 mb s3://%s --endpoint-url %s\n" "$S3_BUCKET" "$S3_ENDPOINT_URL" >&2
  exit 1
fi

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/$APP"

cat > "$TMP/$APP/$APP.pex" <<EOF
#!/usr/bin/env python3
import sys
if '--version' in sys.argv:
    print('$APP 0.0.0-test'); sys.exit(0)
print('running')
EOF
chmod +x "$TMP/$APP/$APP.pex"
echo "dummy deps" > "$TMP/$APP/deps.pex"

# No --quiet. See the upload, see any error.
if ! aws s3 cp "$TMP/$APP" "s3://$S3_BUCKET/$APP/$HASH" \
     --recursive --endpoint-url "$S3_ENDPOINT_URL"; then
  printf "\n❌ Upload failed.\n" >&2
  printf "   endpoint: %s\n" "$S3_ENDPOINT_URL" >&2
  printf "   bucket:   %s\n" "$S3_BUCKET" >&2
  printf "   target:   s3://%s/%s/%s/\n" "$S3_BUCKET" "$APP" "$HASH" >&2
  printf "\n   If this says 'endpoint connection failed': check %s is running\n" "$S3_ENDPOINT_URL" >&2
  printf "   If this says 'bucket does not exist': aws s3 mb s3://%s --endpoint-url %s\n" "$S3_BUCKET" "$S3_ENDPOINT_URL" >&2
  exit 1
fi

# Verify — capture ls output separately so pipefail doesn't mask errors.
LS_OUT=$(aws s3 ls "s3://$S3_BUCKET/$APP/$HASH/" --endpoint-url "$S3_ENDPOINT_URL" 2>&1) || {
  printf "❌ Verify failed:\n%s\n" "$LS_OUT" >&2
  exit 1
}
COUNT=$(echo "$LS_OUT" | grep -c . || true)

if [ "$COUNT" -ge 2 ]; then
  printf "\n✅ Seeded s3://%s/%s/%s/ (%s files)\n" "$S3_BUCKET" "$APP" "$HASH" "$COUNT"
else
  printf "❌ Expected 2 files, found %s:\n%s\n" "$COUNT" "$LS_OUT" >&2
  exit 1
fi
