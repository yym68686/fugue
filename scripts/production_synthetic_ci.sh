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
  git diff --exit-code HEAD origin/main -- "$cold" .github/workflows/ci.yml \
    scripts/{production_synthetic_ci,production_synthetic_ci_build,verify_postgres_cold_synthetic}.sh \
    scripts/postgres_cold_synthetic_objects.jq scripts/postgres_cold_synthetic_source.sh scripts/test_postgres_cold_synthetic.py \
    deploy/environments/production/cnpg-controller/release.json internal/controller/postgres_cold*
  bash scripts/verify_postgres_cold_synthetic.sh "$cold" "${RUNNER_TEMP:?}/cold-fixture/cold.test"
fi
