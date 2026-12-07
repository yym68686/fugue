#!/usr/bin/env bash
set -euo pipefail

declaration=deploy/environments/production/node-file/volume-fixture.json
git fetch origin main
python3 -B -m scripts.verify_production_synthetic_revision HEAD origin/main node-file
bash scripts/verify_node_file_volume_fixture.sh "$declaration"
