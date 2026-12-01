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
if grep -Fq 'permissions.kubeconfig' <<<"$active"; then
  exit 1
fi
standby_options=(
  --set standby=true
  --set "image=registry.example.test/fugue/guardian@$sha"
  --set inputsSecret=fixture-standby-input
  --set 'apiServerPeers[0].ipBlock.cidr=192.0.2.1/32'
  --set 'databasePeers[0].ipBlock.cidr=192.0.2.2/32'
)
standby="$(helm template fixture-admission "$chart" "${standby_options[@]}")"
grep -Fxq 'kind: Deployment' <<<"$standby"
grep -Fq 'automountServiceAccountToken: false' <<<"$standby"
grep -Fq 'registry-rehome-admission-standby' <<<"$standby"
grep -Fq 'path: /standbyz' <<<"$standby"
grep -Fq 'key: standby.json' <<<"$standby"
grep -Fq '192.0.2.1/32' <<<"$standby"
grep -Fq '192.0.2.2/32' <<<"$standby"
if grep -Eq 'path: /healthz|admission\.json|permissions\.kubeconfig|kind: (ValidatingWebhookConfiguration|ClusterRole|RoleBinding)' <<<"$standby"; then
  exit 1
fi
permissions="$(helm template fixture-admission "$chart" "${options[@]}" \
  --set permissions.enabled=true \
  --set permissions.archiveSecret=fixture-sealed \
  --set 'permissions.apiPeers[0].ipBlock.cidr=192.0.2.3/32')"
grep -Fq '192.0.2.3/32' <<<"$permissions"
grep -Fq 'port: 6443' <<<"$permissions"
grep -Fq 'secretName: "fixture-sealed"' <<<"$permissions"
grep -Fq 'chmod 0600 /private/permissions.kubeconfig' <<<"$permissions"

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
expect_failure permissions.apiPeers "${options[@]}" --set permissions.enabled=true
expect_failure permissions.archiveSecret "${options[@]}" --set permissions.enabled=true --set 'permissions.apiPeers[0].ipBlock.cidr=192.0.2.3/32'
expect_failure 'mutually exclusive' "${options[@]}" --set standby=true
expect_failure 'standby cannot take' "${standby_options[@]}" --set "intentDigest=$sha"
expect_failure 'standby cannot take' "${standby_options[@]}" --set "approvalDigest=$sha"
expect_failure 'standby cannot take' "${standby_options[@]}" --set permissions.enabled=true
expect_failure databasePeers --set standby=true --set 'apiServerPeers[0].ipBlock.cidr=192.0.2.1/32'
