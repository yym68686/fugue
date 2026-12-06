#!/usr/bin/env bash
set -euo pipefail

declaration=deploy/environments/production/node-file/volume-fixture.json
git fetch origin main
git diff --exit-code HEAD origin/main -- "$declaration" scripts/verify_node_file_volume_fixture.sh \
  scripts/node_file_volume_fixture.jq scripts/node_file_volume_fixture_ci.sh .github/workflows/ci.yml
bash scripts/verify_node_file_volume_fixture.sh "$declaration"
