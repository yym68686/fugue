#!/usr/bin/env bash
set -euo pipefail
base=${BASE_SHA:?}
[[ "$base" =~ ^[a-f0-9]{40}$ ]]
volume=deploy/environments/production/node-file/volume-fixture.json
cold=deploy/environments/production/postgres-cold/synthetic.json
if ! git diff --quiet "$base" HEAD -- "$volume"; then
  bash scripts/node_file_volume_fixture_ci.sh
fi
if ! git diff --quiet "$base" HEAD -- "$cold"; then
  git fetch origin main
  python3 -B -m scripts.verify_production_synthetic_revision HEAD origin/main postgres-cold
  bash scripts/verify_postgres_cold_synthetic.sh "$cold" "${RUNNER_TEMP:?}/cold-fixture/cold.test"
fi
