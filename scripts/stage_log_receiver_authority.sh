#!/usr/bin/env bash
# Prestage a dedicated identity and an empty Lease. Never apply a Lease
# manifest to an existing object: it might already carry live authority.
set -euo pipefail
storage=${1:?storage declaration required}
authority=${2:?authority declaration required}
[[ "$#" == 2 ]]
ns=fugue-system
name=$(jq -er '.name | strings | select(test("^fugue-telemetry-log-receiver-[a-z0-9-]{1,18}$"))' "$storage")
node=$(jq -er '.node | strings | select(test("^[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?$"))' "$storage")
node_uid=$(jq -er '.nodeUID | strings | select(test("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$"))' "$storage")
class=$(jq -er '.storageClass | strings | select(test("^fugue-log-checkpoints-[a-z0-9-]{1,30}$"))' "$storage")
parent=fugue-fugue-telemetry-agent-log-cursors
kube() { kubectl --request-timeout=10s "$@"; }
actor=(--as="system:serviceaccount:$ns:$name" --as-group=system:serviceaccounts
       --as-group="system:serviceaccounts:$ns" --as-group=system:authenticated)
jq -e --arg name "$name" --arg node "$node" '
  . == {schema:"fugue-log-receiver-authority/v1", name:$name, node:$node}' "$authority" >/dev/null
kube get node "$node" -o json | jq -e --arg uid "$node_uid" '
  .metadata.uid == $uid and .metadata.deletionTimestamp == null and
  any(.status.conditions[]; .type == "Ready" and .status == "True")' >/dev/null
kube -n "$ns" get pvc "$name" -o json | jq -e --arg uid "$node_uid" --arg class "$class" '
  .status.phase == "Bound" and .metadata.deletionTimestamp == null and .spec.storageClassName == $class and
  .metadata.annotations["fugue.pro/storage-node-uid"] == $uid' >/dev/null
kube -n "$ns" get job "$name-probe" -o json | jq -e '
  any(.status.conditions[]; .type == "Complete" and .status == "True")' >/dev/null

verify_empty_lease() {
  jq -e --arg name "$name" --arg ns "$ns" --arg uid "$node_uid" '
    .kind == "Lease" and .metadata.name == $name and .metadata.namespace == $ns and
    .metadata.deletionTimestamp == null and
    .metadata.annotations == {"fugue.pro/log-receiver-node-uid":$uid} and .spec == {holderIdentity:""}' >/dev/null
}
live=$(kube -n "$ns" get lease "$name" -o json --ignore-not-found)
if [[ -n "$live" ]]; then verify_empty_lease <<<"$live"; fi

# Derive the complete access policy from the matched declaration. Validate
# every existing object before creating anything, and make bindings last.
policy=$(jq -nc --arg ns "$ns" --arg name "$name" --arg parent "$parent" --arg node "$node" '
  def rule($group; $resource; $resourceName; $verbs):
    {apiGroups:[$group], resources:[$resource], resourceNames:[$resourceName], verbs:$verbs};
  def role($kind; $metadata; $rules):
    {apiVersion:"rbac.authorization.k8s.io/v1", kind:$kind, metadata:$metadata, rules:$rules};
  def binding($kind; $metadata; $role):
    {apiVersion:"rbac.authorization.k8s.io/v1", kind:$kind, metadata:$metadata,
     subjects:[{kind:"ServiceAccount", name:$name, namespace:$ns}],
     roleRef:{apiGroup:"rbac.authorization.k8s.io", kind:$role.kind, name:$role.metadata.name}};
  {namespace:$ns, name:$name} as $local |
  {name:($name+"-node")} as $cluster |
  role("Role"; $local; [
    rule("coordination.k8s.io"; "leases"; $parent; ["get"]),
    rule("coordination.k8s.io"; "leases"; $name; ["get","update"])
  ]) as $leaseRole |
  role("ClusterRole"; $cluster; [rule(""; "nodes"; $node; ["get"])]) as $nodeRole |
  {apiVersion:"v1", kind:"ServiceAccount", metadata:$local, automountServiceAccountToken:false},
  $leaseRole, $nodeRole,
  binding("RoleBinding"; $local; $leaseRole),
  binding("ClusterRoleBinding"; $cluster; $nodeRole)')

verify_policy_object() {
  jq -e --argjson expected "$1" '
    del(.metadata.uid, .metadata.resourceVersion, .metadata.creationTimestamp, .metadata.managedFields)
    == $expected' >/dev/null
}

missing=()
while IFS= read -r object; do
  kind=$(jq -er '.kind | ascii_downcase' <<<"$object")
  object_name=$(jq -er '.metadata.name' <<<"$object")
  namespace_args=()
  if [[ "$(jq -r '.metadata.namespace // ""' <<<"$object")" == "$ns" ]]; then
    namespace_args=(-n "$ns")
  fi
  existing=$(kube "${namespace_args[@]+${namespace_args[@]}}" get "$kind/$object_name" -o json --ignore-not-found)
  if [[ -z "$existing" ]]; then
    kube create --dry-run=server -f - -o json <<<"$object" | verify_policy_object "$object"
    missing+=("$object")
  else
    if ! verify_policy_object "$object" <<<"$existing"; then
      echo "Existing $kind/$object_name differs from the declared receiver scope." >&2
      exit 1
    fi
  fi
done <<<"$policy"
for object in "${missing[@]+${missing[@]}}"; do
  kube create -f - -o json <<<"$object" | verify_policy_object "$object"
done
permit() { kube "${actor[@]}" auth can-i "$@" --quiet; }
deny() {
  local result
  result=$(kube "${actor[@]}" auth can-i "$@" 2>/dev/null) && return 1
  [[ "$result" == no ]]
}
permit -n "$ns" get "leases.coordination.k8s.io/$parent"
permit -n "$ns" get "leases.coordination.k8s.io/$name"
permit -n "$ns" update "leases.coordination.k8s.io/$name"
permit get "nodes/$node"
deny -n "$ns" update "leases.coordination.k8s.io/$parent"
deny -n "$ns" delete "leases.coordination.k8s.io/$name"
deny -n "$ns" create leases.coordination.k8s.io
deny -n "$ns" list leases.coordination.k8s.io
deny list nodes
deny get nodes/unauthorized-example
deny list pods --all-namespaces
deny watch pods --all-namespaces
deny -n "$ns" get pods --subresource=log
deny -n "$ns" create pods --subresource=exec
deny -n "$ns" get secrets

if [[ -z "$live" ]]; then
  lease=$(jq -nc --arg name "$name" --arg ns "$ns" --arg uid "$node_uid" '
    {apiVersion:"coordination.k8s.io/v1",kind:"Lease",metadata:{name:$name,namespace:$ns,
      annotations:{"fugue.pro/log-receiver-node-uid":$uid}},spec:{holderIdentity:""}}')
  printf '%s\n' "$lease" | kube create --dry-run=server -f - -o json | verify_empty_lease
  printf '%s\n' "$lease" | kube create -f - -o json | verify_empty_lease
fi
kube -n "$ns" get lease "$name" -o json | verify_empty_lease
echo "Receiver identity and empty Lease verified. No discovery or log transfer authority was enabled."
