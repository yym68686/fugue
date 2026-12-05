#!/usr/bin/env bash
set -euo pipefail
base="$BASE_SHA"
if [[ ! "$base" =~ ^[0-9a-f]{40}$ ]] || [[ "$base" == 0000000000000000000000000000000000000000 ]]; then base="$(git rev-parse HEAD^)"; fi
if git diff --quiet "$base" HEAD -- cmd/fugue-observation-identity internal/observationdiagnostics/issuer scripts/rehearse_passive_asn_kubernetes.sh; then exit 0; fi
dir="$(mktemp -d "$RUNNER_TEMP/fugue-diagnostic.XXXXXX")"
cluster="fugue-diagnostic-${GITHUB_SHA:0:12}"
export FUGUE_TEST_DIAGNOSTIC_KIND_KUBECONFIG="$dir/kubeconfig"
curl -fsSL --retry 3 https://github.com/kubernetes-sigs/kind/releases/download/v0.27.0/kind-linux-amd64 -o "$dir/kind"
echo "a6875aaea358acf0ac07786b1a6755d08fd640f4c79b7a2e46681cc13f49a04b  $dir/kind" | sha256sum -c -
chmod 755 "$dir/kind"
trap '"$dir/kind" delete cluster --name "$cluster" --kubeconfig "$FUGUE_TEST_DIAGNOSTIC_KIND_KUBECONFIG"' EXIT
"$dir/kind" create cluster --name "$cluster" --kubeconfig "$FUGUE_TEST_DIAGNOSTIC_KIND_KUBECONFIG" \
  --image kindest/node:v1.32.2@sha256:142f543559cc55d64e1ab9341df08e5ced84bd2e893736da8f51320f26f5950b --wait 120s
pause_ref='registry.k8s.io/pause:3.10'
pause_digest='sha256:ee6521f290b2168b6e0935a181d4cff9be1ac3f505666ef0e3c98fae8199917a'
ctr=(docker exec "$cluster-control-plane" ctr --namespace k8s.io images)
test "$("${ctr[@]}" ls | awk -v ref="$pause_ref" '$1 == ref { print $3 }')" = "$pause_digest"
"${ctr[@]}" tag "$pause_ref" "registry.k8s.io/pause@$pause_digest"
go test -race ./internal/observationdiagnostics/issuer -run '^TestRealKubernetesPodBoundEnrollment$' -count=1
kube=(kubectl --kubeconfig "$FUGUE_TEST_DIAGNOSTIC_KIND_KUBECONFIG")
test "$("${kube[@]}" config current-context)" = "kind-$cluster"
"${kube[@]}" create namespace fugue-system
cluster_uid="$("${kube[@]}" get namespace kube-system -o 'jsonpath={.metadata.uid}')"
namespace_uid="$("${kube[@]}" get namespace fugue-system -o 'jsonpath={.metadata.uid}')"
go build -o "$dir/identity" ./cmd/fugue-observation-identity
material=("$dir/identity" provision-material --kubeconfig "$FUGUE_TEST_DIAGNOSTIC_KIND_KUBECONFIG"
  --generation=r1 --cluster-uid "$cluster_uid" --namespace-uid "$namespace_uid")
name=fugue-observation-identity-r1
"${material[@]}"
for kind in secret configmap; do
  test -z "$("${kube[@]}" -n fugue-system get "$kind" "$name" --ignore-not-found -o name)"
done
"${material[@]}" --apply
secret_uid="$("${kube[@]}" -n fugue-system get secret "$name" -o 'jsonpath={.metadata.uid}')"
"${material[@]}" --apply
test "$secret_uid" = "$("${kube[@]}" -n fugue-system get secret "$name" -o 'jsonpath={.metadata.uid}')"
"${kube[@]}" -n fugue-system get configmap "$name" -o json \
  | jq -e '.immutable == true and (.data | keys) == ["diagnostic-ca.crt", "issuer-tls-ca.crt"]' >/dev/null
