#!/usr/bin/env bash
set -euo pipefail

base=${BASE_SHA:?previous main revision required}
[[ "$base" =~ ^[a-f0-9]{40}$ ]]
dir=deploy/environments/production/observability
storage="$dir/log-receiver-storage.json"
authority="$dir/log-receiver-authority.json"
canary="$dir/log-receiver-canary.json"
provision=scripts/stage_log_receiver_storage.sh
reserve=scripts/stage_log_receiver_authority.sh
scope=scripts/stage_log_receiver_canary.sh
scrape=( "$dir" deploy/helm/fugue/files/fugue-traffic-publication-rules.yml
         scripts/reconcile_prometheus_scrape_policy.py ":(exclude)$storage" ":(exclude)$authority" ":(exclude)$canary" )
workflow=.github/workflows/ci.yml
driver=scripts/observability_configuration_ci.sh

run_scrape=false
run_storage=false
run_authority=false
run_scope=false
if ! git diff --quiet "$base" HEAD -- "${scrape[@]}"; then run_scrape=true; fi
if ! git diff --quiet "$base" HEAD -- "$storage" "$provision"; then run_storage=true; fi
if ! git diff --quiet "$base" HEAD -- "$authority" "$reserve"; then run_authority=true; fi
if ! git diff --quiet "$base" HEAD -- "$canary" "$scope"; then run_scope=true; fi
if [ "$run_scrape$run_storage$run_authority$run_scope" = falsefalsefalsefalse ]; then exit 0; fi

git fetch origin main
if "$run_scrape"; then
  if git diff --quiet HEAD origin/main -- "$driver" "${scrape[@]}"; then
    python3 -m unittest scripts.test_reconcile_prometheus_scrape_policy
    python3 scripts/reconcile_prometheus_scrape_policy.py "$dir/scrape-policy.json" --apply
  else
    echo "A newer observability scrape policy supersedes this run."
  fi
fi
if "$run_storage"; then
  git diff --exit-code HEAD origin/main -- "$workflow" "$driver" "$storage" "$provision"
  bash "$provision" "$storage"
fi
if "$run_authority"; then
  git diff --exit-code HEAD origin/main -- "$workflow" "$driver" "$storage" "$authority" "$reserve"
  bash "$reserve" "$storage" "$authority"
fi
if "$run_scope"; then
  git diff --exit-code HEAD origin/main -- "$workflow" "$driver" "$storage" "$authority" "$canary" "$scope"
  bash "$scope" "$canary" "$storage"
fi
