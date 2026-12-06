#!/usr/bin/env bash
set -euo pipefail
paths=(deploy/environments/production/tls-issuance scripts/publish_tls_issuance_policy.py scripts/test_publish_tls_issuance_policy.py)
if git diff --quiet "$BASE_SHA" HEAD -- "${paths[@]}"; then exit 0; fi
git fetch origin main
if ! git diff --quiet HEAD origin/main -- "${paths[@]}" scripts/publish_tls_issuance_policy_ci.sh; then exit 0; fi
python3 -m unittest scripts.test_publish_tls_issuance_policy
python3 scripts/publish_tls_issuance_policy.py deploy/environments/production/tls-issuance/config.json
