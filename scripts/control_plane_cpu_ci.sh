#!/usr/bin/env bash
set -euo pipefail

targets=deploy/environments/production/node-resource-policy/targets.json
weight=deploy/environments/production/control-plane-cpu/weight.json
paths=("$targets" "$weight" scripts/publish_control_plane_cpu_weight.py
       scripts/install_local_node_resource_policy.py scripts/test_publish_control_plane_cpu_weight.py
       scripts/control_plane_cpu_ci.sh .github/workflows/ci.yml)
git fetch origin main
git diff --exit-code HEAD origin/main -- "${paths[@]}"
python3 -m unittest scripts.test_publish_control_plane_cpu_weight scripts.test_install_local_node_resource_policy
python3 -m scripts.publish_control_plane_cpu_weight "$targets" "$weight"
git fetch origin main
git diff --exit-code HEAD origin/main -- "${paths[@]}"
python3 -m scripts.publish_control_plane_cpu_weight "$targets" "$weight" --apply
