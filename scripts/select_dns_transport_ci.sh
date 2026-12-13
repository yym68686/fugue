#!/usr/bin/env bash
# Sourced by the single DNS transport workflow; read-only paths exit before prewrite.
set -euo pipefail
config=deploy/environments/production/dns-transport/transport.json
base="$BASE_SHA"
if ! [[ "$base" =~ ^[0-9a-f]{40}$ ]] || [[ "$base" == 0000000000000000000000000000000000000000 ]]; then
  base="$(git rev-parse HEAD^)"
fi
python3 -m unittest scripts.test_reconcile_dns_transport scripts.test_verify_diagnostic_candidate scripts.test_recover_dns_transport scripts.test_inspect_dns_predecessor scripts.test_dns_transport_failed_predecessor scripts.test_dns_transport_rollback_authority scripts.test_verify_dns_configuration_revision scripts.test_select_dns_configuration scripts.test_dns_no_endpoint_observation scripts.test_dns_refused_listener
declaration_delta="$(git diff --name-only "$base" HEAD -- "$config")"
inspection=deploy/environments/production/dns-transport/ledger-inspection.json
inspection_delta="$(git diff --name-only "$base" HEAD -- "$inspection")"
preview=deploy/environments/production/dns-transport/refusal-preview.json
preview_delta="$(git diff --name-only "$base" HEAD -- "$preview")"
standby=deploy/environments/production/dns-transport/standby-observation.json
standby_delta="$(git diff --name-only "$base" HEAD -- "$standby")"
if [[ -n "$standby_delta" ]]; then
  if [[ -n "$declaration_delta" || -n "$inspection_delta" || -n "$preview_delta" ]]; then
    echo 'DNS standby observation must be isolated from other transport declarations.' >&2
    exit 1
  fi
  git fetch origin main
  python3 -m scripts.verify_dns_configuration_revision HEAD origin/main transport
  git diff --exit-code HEAD origin/main -- "$standby" scripts/{observe_unselected_dns,test_observe_unselected_dns,check_unselected_dns_roll,test_check_unselected_dns_roll}.py
  python3 -m unittest scripts.test_observe_unselected_dns scripts.test_check_unselected_dns_roll
  python3 -m scripts.observe_unselected_dns "$standby" | tee "$RUNNER_TEMP/dns-standby-observation.json"
  echo 'standby_observed=true' >> "$GITHUB_OUTPUT"
  exit 0
fi
if [[ -f "$preview" && -n "$preview_delta" ]]; then
  if [[ -n "$declaration_delta" || -n "$inspection_delta" ]]; then echo "Refusal preview must be isolated from other declarations." >&2; exit 1; fi
  git fetch origin main
  python3 -m scripts.verify_dns_configuration_revision HEAD origin/main transport
  git diff --quiet HEAD origin/main -- "$preview" scripts/preview_dns_refused_stage.py
  export FUGUE_DNS_OBSERVATION_VERIFIER="$RUNNER_TEMP/fugue-refusal-preview-verify"
  go build -trimpath -o "$FUGUE_DNS_OBSERVATION_VERIFIER" ./cmd/fugue-dns-observation-verify
  go build -trimpath -o "$RUNNER_TEMP/fugue-refusal-preview-observe" ./cmd/fugue-dns-observe
  python3 -m scripts.preview_dns_refused_stage "$preview" deploy/environments/production/dns-observation/public.json "$RUNNER_TEMP/fugue-refusal-preview-observe" "$FUGUE_DNS_OBSERVATION_VERIFIER"
  exit 0
fi
if [[ -f "$inspection" && -n "$inspection_delta" ]]; then
  if [[ -n "$declaration_delta" ]]; then echo "Ledger inspection must be isolated from listener mutations." >&2; exit 1; fi
  git fetch origin main
  python3 -m scripts.verify_dns_configuration_revision HEAD origin/main transport
  git diff --quiet HEAD origin/main -- "$inspection" scripts/inspect_dns_rollback_ledger.py
  python3 -m unittest scripts.test_inspect_dns_rollback_ledger
  echo 'inspected=true' >> "$GITHUB_OUTPUT"
  python3 -m scripts.inspect_dns_rollback_ledger "$inspection" | tee "$RUNNER_TEMP/dns-rollback-ledger-inspection.json"
  exit 0
fi
if [[ -z "$declaration_delta" ]]; then
  echo "DNS transport tooling validated; no new listener declaration to apply."
  exit 0
fi
git fetch origin main
if ! python3 -m scripts.verify_dns_configuration_revision HEAD origin/main transport; then
  echo "Newer DNS transport configuration supersedes this run."
  exit 0
fi
if jq -e 'has("recovery") or has("recoveries") or has("handoffs")' "$config" >/dev/null; then
  export FUGUE_DNS_OBSERVATION_VERIFIER="$RUNNER_TEMP/fugue-dns-observation-verify"
  verifier_revision="$(jq -r '.verifier_revision // empty' "$config")"
  if [[ -n "$verifier_revision" ]]; then
    bash scripts/build_dns_observation_verifier.sh "$verifier_revision" "$FUGUE_DNS_OBSERVATION_VERIFIER"
  else
    go build -trimpath -o "$FUGUE_DNS_OBSERVATION_VERIFIER" ./cmd/fugue-dns-observation-verify
  fi
fi
echo 'selected=true' >> "$GITHUB_OUTPUT"
