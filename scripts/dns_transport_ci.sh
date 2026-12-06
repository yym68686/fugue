#!/usr/bin/env bash
set -euo pipefail
config=deploy/environments/production/dns-transport/transport.json
if jq -e 'has("acme_handoff")' "$config" >/dev/null; then
  args=()
  if [[ "$1" == apply ]]; then
    args+=(--apply)
    output=result
  else
    python3 -m unittest scripts.test_platform_acme_dns_handoff scripts.test_publish_platform_acme_lease
    output=prewrite
  fi
  python3 -m scripts.platform_acme_dns_handoff "$config" "${args[@]}" --revision "$GITHUB_SHA" \
    --home "$HOME/.local/state/fugue-platform-wildcard" --verifier "$FUGUE_DNS_OBSERVATION_VERIFIER" \
    --evidence "$RUNNER_TEMP/dns-transport-$output.json"
  exit 0
fi
args=()
if [[ "$1" == apply ]]; then
  if jq -e 'has("handoffs")' "$config" >/dev/null; then
    go build -trimpath -o "$FUGUE_DNS_OBSERVATION_VERIFIER" ./cmd/fugue-dns-observation-verify
    go build -trimpath -o "$RUNNER_TEMP/fugue-dns-observe" ./cmd/fugue-dns-observe
    args+=(--public-observation deploy/environments/production/dns-observation/public.json
           --observer "$RUNNER_TEMP/fugue-dns-observe" --verifier "$FUGUE_DNS_OBSERVATION_VERIFIER")
  fi
  git fetch origin main
  python3 -m scripts.verify_dns_configuration_revision HEAD origin/main transport
  python3 -m scripts.reconcile_dns_transport "$config" --apply --evidence "$RUNNER_TEMP/dns-transport-result.json" "${args[@]}"
elif [[ "$1" == prewrite ]]; then
  python3 -m scripts.reconcile_dns_transport "$config" --evidence "$RUNNER_TEMP/dns-transport-prewrite.json"
else
  exit 2
fi
