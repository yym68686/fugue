#!/usr/bin/env bash
set -euo pipefail
umask 077
python3 -B -m unittest scripts.test_renew_platform_wildcard scripts.test_platform_acme_signer
if [[ -f deploy/environments/production/platform-wildcard/readers-preview.json ]]; then
  python3 -B -m unittest scripts.test_publish_platform_acme_lease
fi
mkdir -p "$HOME/.local/state"
python3 -B -m scripts.renew_platform_wildcard deploy/environments/production/platform-wildcard/renewal.json \
  --base "${BASE_SHA:-}" --revision "$GITHUB_SHA" --home "$HOME/.local/state/fugue-platform-wildcard"
