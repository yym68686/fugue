#!/usr/bin/env bash
# Install only the inactive admission foundation, never enroll workloads.
set -euo pipefail
cd "$(dirname "$0")/.."
values=deploy/environments/production/origin-vip/admission-foundation.json
kind=admissionregistration.k8s.io/v1beta1/MutatingAdmissionPolicy
mode=${1:?expected --check or --apply}
[[ $# == 1 && ( "$mode" == --check || "$mode" == --apply ) ]]
jq -e '. == {originServiceLeaseAdmission:{enabled:true,targets:[]}}' "$values" >/dev/null
dir=$(mktemp -d)
manifest="$dir/admission.yaml"
trap 'if [[ -f "$manifest" ]]; then rm -- "$manifest"; fi; rmdir -- "$dir"' EXIT
helm template fugue deploy/helm/fugue --namespace fugue-system \
  --values "$values" --api-versions "$kind" \
  --show-only templates/origin-service-admission.yaml >"$manifest"
[[ $(grep -c '^kind: ' "$manifest") == 8 ]]
[[ $(grep -F -c 'in []' "$manifest") == 3 ]]
if [[ "$mode" == --check ]]; then
  exit 0
fi

kube() {
  if [[ "${FUGUE_ORIGIN_VIP_FOUNDATION_TEST_CONTAINER:-}" == fugue-vip-admission-foundation ]]; then
    docker exec -i fugue-vip-admission-foundation kubectl "$@"
  else
    kubectl "$@"
  fi
}
kube --request-timeout=10s get --raw=/readyz >/dev/null
kube --request-timeout=10s get --raw=/apis/admissionregistration.k8s.io/v1beta1 |
  jq -e '[.resources[].name] | index("mutatingadmissionpolicies") != null and index("mutatingadmissionpolicybindings") != null' >/dev/null

# Keep this bootstrap one-way. Never overwrite an enrollment or remove a
# protection if a later release starts issuing VIP leases before a retry.
kube --request-timeout=15s get mutatingadmissionpolicy fugue-fugue-origin-pod-cohort \
  --ignore-not-found -o json |
  jq -es 'length == 0 or (length == 1 and (.[0].spec.matchConditions | any(.[]; .name == "enrolled-origin-application" and (.expression | endswith(" in []")))))' >/dev/null

field_manager=fugue-origin-admission-foundation
kube --request-timeout=15s apply --server-side --dry-run=server --field-manager="$field_manager" -f - -o name <"$manifest"
kube --request-timeout=15s apply --server-side --field-manager="$field_manager" -f - -o name <"$manifest"

for ((attempt=0; attempt<15; attempt++)); do
  if kube --request-timeout=5s get validatingadmissionpolicy \
    fugue-fugue-origin-service fugue-fugue-origin-pod-cohort fugue-fugue-origin-endpoints -o json |
    jq -e '.items | length == 3 and all(.[]; .status.observedGeneration == .metadata.generation and (.status | has("typeChecking")) and ((.status.typeChecking.expressionWarnings // []) | length) == 0)' >/dev/null; then
    echo 'Origin admission foundation is type-checked; direct enrollment remains empty.'
    exit 0
  fi
  sleep 1
done
echo 'Origin validating admission policies did not type-check cleanly' >&2
exit 1
