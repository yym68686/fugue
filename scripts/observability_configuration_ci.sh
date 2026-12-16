#!/usr/bin/env bash
set -euo pipefail

base=${BASE_SHA:?previous main revision required}
[[ "$base" =~ ^[a-f0-9]{40}$ ]]
dir=deploy/environments/production/observability
storage="$dir/log-receiver-storage.json"
authority="$dir/log-receiver-authority.json"
canary="$dir/log-receiver-canary.json"
baseline="$dir/log-receiver-baseline.json"
standby="$dir/log-receiver-standby.json"
courier="$dir/log-courier-probe.json"
courier_support=(scripts/verify_log_courier_route.sh scripts/log_courier_probe_objects.jq scripts/test_log_courier_probe.py)
handoff="$dir/log-handoff-preflight.json"
handoff_support=(scripts/verify_log_handoff_preflight.py scripts/test_verify_log_handoff_preflight.py)
worker_metrics=( "$dir"/worker-direct-observation-*.json )
provision=scripts/stage_log_receiver_storage.sh
reserve=scripts/stage_log_receiver_authority.sh
scope=scripts/stage_log_receiver_canary.sh
markers=scripts/verify_log_receiver_baseline.sh
standby_script=scripts/stage_log_receiver_standby.sh
standby_fixture=scripts/log_receiver_standby_objects.jq
standby_tests=scripts/test_log_receiver_standby.py
stage_worker=scripts/stage_worker_direct_observation.sh
verify_worker=scripts/verify_worker_direct_observation.sh
worker_support=( scripts/worker_relay_placement.py scripts/reconcile_prometheus_scrape_policy.py "$dir/scrape-policy.json" "$stage_worker" "$verify_worker" deploy/helm/fugue-direct-observation
                 scripts/provision_direct_observation_tls.sh scripts/test_worker_direct_observation.py
                 scripts/worker_direct_observation_targets.jq scripts/worker_direct_observation_legacy.jq scripts/worker_direct_observation_nodes.jq
                 scripts/worker_direct_observation_placement.jq scripts/worker_direct_observation_stopped.jq )
scrape=( "$dir" deploy/helm/fugue/files/fugue-traffic-publication-rules.yml
         deploy/helm/fugue/files/fugue-backup-freshness-rules.yml
         scripts/reconcile_prometheus_scrape_policy.py ":(exclude)$storage" ":(exclude)$authority" ":(exclude)$canary" ":(exclude)$baseline" ":(exclude)$standby"
         ":(exclude)$courier" ":(exclude)$handoff" ":(exclude,glob)$dir/worker-direct-observation-*.json" )
workflow=.github/workflows/ci.yml
driver=scripts/observability_configuration_ci.sh

run_scrape=false
run_storage=false
run_authority=false
run_scope=false
run_baseline=false
run_standby=false
run_courier=false
run_handoff=false
run_workers=false
if ! git diff --quiet "$base" HEAD -- "${scrape[@]}"; then run_scrape=true; fi
if ! git diff --quiet "$base" HEAD -- "$storage" "$provision"; then run_storage=true; fi
if ! git diff --quiet "$base" HEAD -- "$authority" "$reserve"; then run_authority=true; fi
if ! git diff --quiet "$base" HEAD -- "$canary" "$scope"; then run_scope=true; fi
if ! git diff --quiet "$base" HEAD -- "$baseline" "$markers"; then run_baseline=true; fi
if ! git diff --quiet "$base" HEAD -- "$standby"; then run_standby=true; fi
if ! git diff --quiet "$base" HEAD -- "$courier"; then run_courier=true; fi
if ! git diff --quiet "$base" HEAD -- "$handoff" "${handoff_support[@]}"; then run_handoff=true; fi
if ! git diff --quiet "$base" HEAD -- ":(glob)$dir/worker-direct-observation-*.json"; then run_workers=true; fi
if [ "$run_scrape$run_storage$run_authority$run_scope$run_baseline$run_standby$run_courier$run_handoff$run_workers" = falsefalsefalsefalsefalsefalsefalsefalsefalse ]; then exit 0; fi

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
if "$run_baseline"; then
  git diff --exit-code HEAD origin/main -- "$workflow" "$driver" "$storage" "$authority" "$canary" "$baseline" "$markers"
  bash "$markers" "$baseline" "$canary" "$storage"
fi
if "$run_standby"; then
  git diff --exit-code HEAD origin/main -- "$workflow" "$driver" "$storage" "$authority" "$canary" "$standby" "$standby_script" "$standby_fixture" "$standby_tests"
  python3 -B -m unittest scripts.test_log_receiver_standby
  bash "$standby_script" "$standby" "$canary" "$storage"
fi
if "$run_courier" && [[ -f "$courier" ]]; then
  git diff --exit-code HEAD origin/main -- "$workflow" "$driver" "$courier" "${courier_support[@]}"
  python3 -B -m unittest scripts.test_log_courier_probe
  bash "${courier_support[0]}" "$courier"
fi
if "$run_handoff"; then
  git diff --exit-code HEAD origin/main -- "$workflow" "$driver" "$handoff" "$storage" "$canary" "$courier" "$standby" "${handoff_support[@]}"
  python3 -B -m unittest scripts.test_verify_log_handoff_preflight
  python3 -B -m scripts.verify_log_handoff_preflight
fi
if "$run_workers"; then
  [[ $(git diff --name-only --diff-filter=D "$base" HEAD -- ":(glob)$dir/worker-direct-observation-*.json" | wc -l) == 0 ]]
  candidates=()
  for config in "${worker_metrics[@]}"; do
    [[ -f "$config" ]] || continue
    if ! git diff --quiet "$base" HEAD -- "$config"; then candidates+=("$config"); fi
  done
  # At most one new comparison; an already-paused predecessor can be
  # reconciled first in the same push without reopening its credential grant.
  [[ ${#candidates[@]} == 1 || ${#candidates[@]} == 2 ]]
  paused=() compare=() serving=()
  for config in "${candidates[@]}"; do
    case "$(jq -er .state "$config")" in
      paused) paused+=("$config") ;;
      compare) compare+=("$config") ;;
      serving) serving+=("$config") ;;
      *) exit 1 ;;
    esac
  done
  [[ ${#paused[@]} -le 1 && ${#compare[@]} -le 1 ]]
  git diff --exit-code HEAD origin/main -- "$workflow" "$driver" "${candidates[@]}" "${worker_support[@]}"
  python3 -B -m unittest scripts.test_worker_direct_observation
  for config in ${paused[@]+"${paused[@]}"} ${compare[@]+"${compare[@]}"} ${serving[@]+"${serving[@]}"}; do
    git fetch origin main
    git diff --exit-code HEAD origin/main -- "$workflow" "$driver" "${candidates[@]}" "${worker_support[@]}"
    bash "$stage_worker" "$config"
  done
fi
if ! "$run_workers" && "$run_scrape"; then
  paused_all=()
  for config in "${worker_metrics[@]}"; do
    [[ -f "$config" ]] || continue
    if [[ "$(jq -er .state "$config")" == paused ]]; then paused_all+=("$config"); fi
  done
  if [[ ${#paused_all[@]} -gt 0 ]]; then
    git diff --exit-code HEAD origin/main -- "$workflow" "$driver" "${paused_all[@]}" "${worker_support[@]}"
    python3 -B -m unittest scripts.test_worker_direct_observation
    for config in "${paused_all[@]}"; do
      git fetch origin main
      git diff --exit-code HEAD origin/main -- "$workflow" "$driver" "${paused_all[@]}" "${worker_support[@]}"
      bash "$stage_worker" "$config"
    done
  fi
fi
