#!/usr/bin/env bash
set -euo pipefail

chart="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
helm lint "$chart"
reserved="$(helm template fixture-admission "$chart")"
for kind in Service NetworkPolicy; do
  grep -Fxq "kind: $kind" <<<"$reserved"
done
if grep -Fxq 'kind: Deployment' <<<"$reserved"; then
  exit 1
fi
grep -Fq 'egress: []' <<<"$reserved"
grep -Fq 'ingress: []' <<<"$reserved"

sha="sha256:$(printf '%064x' 1)"
options=(
  --set active=true
  --set "image=registry.example.test/fugue/guardian@$sha"
  --set "intentDigest=$sha"
  --set "approvalDigest=sha256:$(printf '%064x' 2)"
  --set inputsSecret=fixture-input
  --set 'apiServerPeers[0].ipBlock.cidr=192.0.2.1/32'
  --set 'databasePeers[0].ipBlock.cidr=192.0.2.2/32'
)
active="$(helm template fixture-admission "$chart" "${options[@]}")"
grep -Fxq 'kind: Deployment' <<<"$active"
grep -Fq 'automountServiceAccountToken: false' <<<"$active"
grep -Fq 'name: stage-private-inputs' <<<"$active"
grep -Fq 'registry-rehome-admission' <<<"$active"
grep -Fq 'path: /healthz' <<<"$active"
grep -Fq 'chmod 0600' <<<"$active"

expect_failure() {
  local expected="$1"
  shift
  local output
  if output="$(helm template fixture-admission "$chart" "$@" 2>&1)"; then
    printf 'chart accepted inputs missing %s\n' "$expected" >&2
    return 1
  fi
  grep -Fq "$expected" <<<"$output"
}

expect_failure apiServerPeers --set active=true
expect_failure databasePeers --set active=true --set 'apiServerPeers[0].ipBlock.cidr=192.0.2.1/32'
expect_failure 'image must be pinned' "${options[@]}" --set image=registry.example.test/fugue/guardian:latest
expect_failure 'intentDigest and approvalDigest' "${options[@]}" --set approvalDigest=invalid
