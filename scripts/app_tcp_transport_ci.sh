#!/usr/bin/env bash
set -euo pipefail
base=${BASE_SHA:?}
[[ "$base" =~ ^[a-f0-9]{40}$ && "$base" != 0000000000000000000000000000000000000000 ]]
config=deploy/environments/production/app-tcp-transport/listeners.json
driver=scripts/reconcile_app_tcp_transport.py
if git diff --quiet "$base" HEAD -- "$config" "$driver"; then exit 0; fi
git fetch origin main
git diff --exit-code HEAD origin/main -- "$config" "$driver" "$0" .github/workflows/ci.yml \
  scripts/reconcile_front_probe_transport.py scripts/observe_front_candidate.py
python3 "$driver" "$config" --apply --evidence "${RUNNER_TEMP:?}/app-tcp-transport.json"
