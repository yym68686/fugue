#!/usr/bin/env bash
set -euo pipefail
dir=deploy/releases/direct-observation
git fetch origin main
git diff --exit-code HEAD origin/main -- "$dir" deploy/helm/fugue-direct-observation \
  scripts/{prepare_direct_observation_release,provision_direct_observation_tls,verify_direct_observation}.sh
bash scripts/verify_direct_observation.sh "$dir/values.json" --preflight
stem=$(jq -er '.relay.secret | sub("-relay$"; "")' "$dir/values.json")
test "$(jq -er '.scraper.secret' "$dir/values.json")" = "$stem-scraper"
bash scripts/provision_direct_observation_tls.sh fugue-system "$stem" \
  "$(jq -er '.relay.serverName' "$dir/values.json")" "$(jq -er '.scraper.clientName' "$dir/values.json")" --apply
