#!/usr/bin/env bash
# Prestage only an isolated namespace and Pod metadata authorization. This
# lane must not seed or edit a Lease, deploy a collector or read log bytes.
set -euo pipefail
manifest=${1:?canary declaration required}
storage=${2:?receiver storage declaration required}
[[ "$#" == 2 ]]
ns=$(jq -er '.namespace | strings | select(test("^fg-fugue-log-receiver-canary-[0-9]{2}$"))' "$manifest")
receiver=$(jq -er '.name | strings | select(test("^fugue-telemetry-log-receiver-[a-z0-9-]{1,18}$"))' "$storage")
jq -e --arg ns "$ns" --arg receiver "$receiver" '
  . == {schema:"fugue-log-receiver-canary/v1",namespace:$ns,receiver:$receiver}' "$manifest" >/dev/null
system=fugue-system
kube() { kubectl --request-timeout=10s "$@"; }
kube -n "$system" get serviceaccount "$receiver" -o json | jq -e '
  .metadata.deletionTimestamp == null and .automountServiceAccountToken == false' >/dev/null
kube -n "$system" get lease "$receiver" -o json | jq -e '
  .metadata.deletionTimestamp == null and .spec == {holderIdentity:""} and
  (.metadata.annotations | keys) == ["fugue.pro/log-receiver-node-uid"]' >/dev/null

namespace=$(jq -nc --arg ns "$ns" '
  {apiVersion:"v1",kind:"Namespace",metadata:{name:$ns,labels:{"fugue.pro/log-receiver-canary":"true",
    "pod-security.kubernetes.io/enforce":"restricted"}}}')
current=$(kube get namespace "$ns" -o json --ignore-not-found)
if [[ -z "$current" ]]; then
  kube create -f - -o name <<<"$namespace"
fi
kube get namespace "$ns" -o json | jq -e --arg ns "$ns" '
  .metadata.name == $ns and .metadata.deletionTimestamp == null and .status.phase == "Active" and
  .metadata.labels["fugue.pro/log-receiver-canary"] == "true" and
  .metadata.labels["pod-security.kubernetes.io/enforce"] == "restricted"' >/dev/null

policy=$(jq -nc --arg ns "$ns" --arg receiver "$receiver" --arg system "$system" '
  {namespace:$ns,name:$receiver} as $meta |
  {apiVersion:"rbac.authorization.k8s.io/v1",kind:"Role",metadata:$meta,
   rules:[{apiGroups:[""],resources:["pods"],verbs:["list","watch"]}]},
  {apiVersion:"rbac.authorization.k8s.io/v1",kind:"RoleBinding",metadata:$meta,
   subjects:[{kind:"ServiceAccount",name:$receiver,namespace:$system}],
   roleRef:{apiGroup:"rbac.authorization.k8s.io",kind:"Role",name:$receiver}}')

exact_policy() {
  jq -e --argjson expected "$1" '
    del(.metadata.uid,.metadata.resourceVersion,.metadata.creationTimestamp,.metadata.managedFields)
    == $expected' >/dev/null
}
missing=()
while IFS= read -r object; do
  kind=$(jq -er '.kind | ascii_downcase' <<<"$object")
  live=$(kube -n "$ns" get "$kind/$receiver" -o json --ignore-not-found)
  if [[ -z "$live" ]]; then
    kube create --dry-run=server -f - -o json <<<"$object" | exact_policy "$object"
    missing+=("$object")
  else
    exact_policy "$object" <<<"$live"
  fi
done <<<"$policy"
for object in "${missing[@]+${missing[@]}}"; do
  kube create -f - -o json <<<"$object" | exact_policy "$object"
done

identity=(--as="system:serviceaccount:$system:$receiver" --as-group=system:serviceaccounts
          --as-group="system:serviceaccounts:$system" --as-group=system:authenticated)
deny() {
  local reply
  reply=$(kube "${identity[@]}" auth can-i "$@" 2>/dev/null) && return 1
  [[ "$reply" == no ]]
}
for verb in list watch; do
  kube "${identity[@]}" auth can-i -n "$ns" "$verb" pods --quiet
  deny -n "$system" "$verb" pods
  deny "$verb" pods --all-namespaces
done
deny -n "$ns" get pods
deny -n "$ns" get pods --subresource=log
deny -n "$ns" create pods --subresource=exec
deny -n "$ns" list secrets
deny -n "$ns" create pods
echo "Isolated canary namespace Pod LIST/WATCH authorized; receiver remains unowned and inactive."
