#!/usr/bin/env bash
# Exercise the released receiver on its target node without mounting CRI logs,
# changing source selection, or writing the ownership Lease. The Job exits.
set -euo pipefail
config=${1:?standby declaration required}
canary=${2:?canary declaration required}
storage=${3:?storage declaration required}
[[ $# == 3 ]]
system=fugue-system
parent=fugue-fugue-telemetry-agent-log-cursors
incumbent=fugue-fugue-telemetry-agent
label=fugue.pro/log-receiver-standby
receiver=$(jq -er '.name | strings | select(test("^fugue-telemetry-log-receiver-[a-z0-9-]{1,18}$"))' "$storage")
node=$(jq -er '.node | strings | select(test("^[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?$"))' "$storage")
node_uid=$(jq -er '.nodeUID | strings | select(test("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$"))' "$storage")
scope=$(jq -er '.namespace | strings | select(test("^fg-fugue-log-receiver-canary-[0-9]{2}$"))' "$canary")
[[ $(jq -er .receiver "$canary") == "$receiver" ]]
run=$(jq -er '.run | numbers | select(. == floor and . >= 1 and . <= 999)' "$config")
revision=$(jq -er '.sourceCommit | strings | select(test("^[a-f0-9]{40}$"))' "$config")
image=$(jq -er '.image | strings | select(test("^ghcr[.]io/yym68686/fugue-telemetry-agent@sha256:[a-f0-9]{64}$"))' "$config")
jq -e --arg receiver "$receiver" --arg scope "$scope" --arg revision "$revision" --arg image "$image" --argjson run "$run" '
  . == {schema:"fugue-log-receiver-standby/v1", receiver:$receiver, namespace:$scope, run:$run, sourceCommit:$revision, image:$image}' "$config" >/dev/null
job="$receiver-idle-$run"
kube() { kubectl --request-timeout=10s "$@"; }

live_receiver() {
  kube -n "$system" get "lease/$receiver" -o json | jq -ce --arg uid "$node_uid" '
    select(.metadata.deletionTimestamp == null and .spec == {holderIdentity:""} and
      .metadata.annotations == {"fugue.pro/log-receiver-node-uid":$uid}) |
    {uid:.metadata.uid,version:.metadata.resourceVersion}'
}
live_parent() {
  kube -n "$system" get "lease/$parent" -o json | jq -er '
    select(.metadata.deletionTimestamp == null and (.spec.holderIdentity|length)>0 and
      (.metadata.annotations|keys)==["fugue.pro/log-checkpoint-pointer"] and
      (.metadata.annotations["fugue.pro/log-checkpoint-pointer"]|test("^[ab]:[a-f0-9]{64}$"))) |
    .metadata.uid'
}
check_incumbent() {
  kube -n "$system" get "deploy/$incumbent" -o json | jq -e --arg image "$image" --arg revision "$revision" '
    .metadata.deletionTimestamp == null and .status.observedGeneration == .metadata.generation and
    .spec.replicas == 1 and .status.readyReplicas == 1 and .status.updatedReplicas == 1 and
    .spec.template.metadata.annotations["fugue.pro/source-commit"] == $revision and
    any(.spec.template.spec.containers[]; .name == "telemetry-agent" and .image == $image)' >/dev/null
}
check_incumbent
initial=$(live_receiver)
lease_uid=$(jq -er .uid <<<"$initial")
parent_uid=$(live_parent)
kube get "node/$node" -o json | jq -e --arg uid "$node_uid" --arg node "$node" '
  .metadata.uid==$uid and .metadata.deletionTimestamp==null and .spec.unschedulable!=true and
  .metadata.labels["kubernetes.io/hostname"]==$node and
  any(.status.conditions[]; .type=="Ready" and .status=="True") and
  any(.status.conditions[]; .type=="DiskPressure" and .status=="False")' >/dev/null
kube -n "$system" get "sa/$receiver" -o json | jq -e '
  .metadata.deletionTimestamp==null and .automountServiceAccountToken==false' >/dev/null
pvc=$(kube -n "$system" get "pvc/$receiver" -o json)
storage_class=$(jq -er .storageClass "$storage")
pvc_uid=$(jq -er --arg uid "$node_uid" --arg class "$storage_class" '
  select(.status.phase=="Bound" and .metadata.deletionTimestamp==null and .spec.storageClassName==$class and
    .metadata.annotations["fugue.pro/storage-node-uid"]==$uid and .spec.accessModes==["ReadWriteOnce"]) | .metadata.uid' <<<"$pvc")
pv=$(jq -er '.spec.volumeName | select(test("^pvc-[a-f0-9-]+$"))' <<<"$pvc")
kube get "pv/$pv" -o json | jq -e --arg uid "$pvc_uid" --arg node "$node" --arg class "$storage_class" '
  .metadata.deletionTimestamp==null and .status.phase=="Bound" and .spec.claimRef.uid==$uid and
  .spec.storageClassName==$class and .spec.persistentVolumeReclaimPolicy=="Retain" and .spec.hostPath==null and
  (.spec.local.path | type=="string" and startswith("/var/lib/rancher/k3s/storage/")) and
  .spec.nodeAffinity.required.nodeSelectorTerms==[{matchExpressions:[{key:"kubernetes.io/hostname",operator:"In",values:[$node]}]}]' >/dev/null
kube get "namespace/$scope" -o json | jq -e '
  .metadata.deletionTimestamp==null and .status.phase=="Active" and
  .metadata.labels["fugue.pro/log-receiver-canary"]=="true" and
  .metadata.labels["pod-security.kubernetes.io/enforce"]=="restricted"' >/dev/null

actor=(--as="system:serviceaccount:$system:$receiver" --as-group=system:serviceaccounts
       --as-group="system:serviceaccounts:$system" --as-group=system:authenticated)
permit() { kube "${actor[@]}" auth can-i "$@" --quiet; }
deny() {
  local result
  result=$(kube "${actor[@]}" auth can-i "$@" 2>/dev/null) && return 1
  [[ "$result" == no ]]
}
permit -n "$system" get "leases.coordination.k8s.io/$receiver"
permit -n "$scope" list pods
permit -n "$scope" watch pods
deny -n "$system" update "leases.coordination.k8s.io/$parent"
deny -n "$system" list pods
deny -n "$scope" get pods --subresource=log
deny -n "$scope" create pods --subresource=exec
deny list pods --all-namespaces
deny -n "$system" get secrets

v4='^([0-9]{1,3}[.]){3}[0-9]{1,3}$'
api_ip=$(kube -n default get svc kubernetes -o json | jq -er --arg re "$v4" '
  select(.spec.type=="ClusterIP" and .spec.clusterIPs==[.spec.clusterIP] and
    any(.spec.ports[]; .protocol=="TCP" and .port==443 and .targetPort==6443)) | .spec.clusterIP | select(test($re))')
endpoint_ip=$(kube -n default get endpointslices -l kubernetes.io/service-name=kubernetes -o json | jq -er --arg re "$v4" '
  [.items[]|select(.addressType=="IPv4" and any(.ports[]; .protocol=="TCP" and .port==6443)) |
   .endpoints[] | select(.conditions.ready==true) | .addresses[]] | select(length==1) | .[0] | select(test($re))')
objects=$(jq -nc --arg system "$system" --arg receiver "$receiver" --arg scope "$scope" \
  --arg job "$job" --arg selectorKey "$label" --arg node "$node" --arg nodeUID "$node_uid" \
  --arg pvcUID "$pvc_uid" --arg leaseUID "$lease_uid" --arg revision "$revision" --arg image "$image" \
  --arg apiIP "$api_ip" --arg endpointIP "$endpoint_ip" -f scripts/log_receiver_standby_objects.jq)
normalize() {
  jq -Sc 'del(.status,.metadata.name,.metadata.generateName,.metadata.uid,.metadata.resourceVersion,.metadata.generation,.metadata.creationTimestamp,
    .metadata.managedFields,.spec.selector,.spec.template.metadata.creationTimestamp,
    .metadata.labels["batch.kubernetes.io/controller-uid"],.metadata.labels["controller-uid"],
    .metadata.labels["batch.kubernetes.io/job-name"],.metadata.labels["job-name"],
    .spec.template.metadata.labels["batch.kubernetes.io/controller-uid"],.spec.template.metadata.labels["controller-uid"],
    .spec.template.metadata.labels["batch.kubernetes.io/job-name"],.spec.template.metadata.labels["job-name"])'
}
while IFS= read -r object; do
  kind=$(jq -er '.kind | ascii_downcase' <<<"$object")
  dry_run=$(jq -c 'del(.metadata.name) | .metadata.generateName="log-standby-validation-"' <<<"$object")
  expected=$(kube create --dry-run=server -f - -o json <<<"$dry_run" | normalize)
  current=$(kube -n "$system" get "$kind/$job" -o json --ignore-not-found)
  if [[ -z "$current" ]]; then
    [[ $(live_receiver) == "$initial" && $(live_parent) == "$parent_uid" ]]
    current=$(kube create -f - -o json <<<"$object")
  fi
  jq -e --arg job "$job" '.metadata.name==$job and .metadata.deletionTimestamp==null' <<<"$current" >/dev/null
  if [[ $(normalize <<<"$current") != "$expected" ]]; then
    echo "Existing $kind/$job differs from the standby-only declaration." >&2
    exit 1
  fi
done <<<"$objects"
job_uid=$(jq -er '.metadata.uid as $uid | select(.spec.selector=={matchLabels:{"batch.kubernetes.io/controller-uid":$uid}}) | $uid' <<<"$current")
pod=
for ((attempt=0; attempt<36; attempt++)); do
  observed=$(kube -n "$system" get pods -l "$label=$job" -o json | jq -c --arg uid "$job_uid" --arg node "$node" '
    .items | select(length==1) | .[0] |
    select(.metadata.deletionTimestamp==null and .spec.nodeName==$node and .status.phase=="Running" and
      any(.metadata.ownerReferences[]; .kind=="Job" and .controller==true and .uid==$uid))')
  if [[ -z "$observed" ]]; then
    if kube -n "$system" get "job/$job" -o json | jq -e 'any(.status.conditions[]?; .type=="Failed" and .status=="True")' >/dev/null; then
      echo "Standby Job exited before the idle check; the receiver remains unauthorized." >&2
      exit 1
    fi
  fi
  pod=$(jq -r --arg image "$image" '
    select(any(.status.containerStatuses[]?; .name=="standby" and .ready==true and .restartCount==0 and .imageID==$image)) |
    .metadata.name' <<<"$observed")
  [[ -z "$pod" ]] || break
  sleep 3
done
[[ -n "$pod" ]] || { echo "No ready standby Pod with the declared image and node was observed." >&2; exit 1; }

assert_idle() {
  local snapshot metrics
  snapshot=$(kube -n "$system" exec "$pod" -c standby -- /bin/busybox wget -q -T 3 -O - http://127.0.0.1:7834/readyz)
  jq -e '.status=="ok" and (.pipeline |
    .running and .kubernetes_log_pipeline and .kubernetes_log_errors==0 and .kubernetes_log_pods==0 and
    .kubernetes_log_lines==0 and .received==0 and .exported==0 and .otlp_requests==0)' <<<"$snapshot" >/dev/null
  metrics=$(kube -n "$system" exec "$pod" -c standby -- /bin/busybox wget -q -T 3 -O - http://127.0.0.1:7834/metrics)
  awk '
    /^fugue_telemetry_pipeline_(node_log_spool_acquired|kubernetes_log_(reads|checkpoint_last_saved_timestamp_seconds|discovery_complete)) / {
      if (++seen[$1] != 1 || $2 != 0) bad=1
      total++
    }
    END {exit !(total==4 && !bad)}' <<<"$metrics"
  [[ $(live_receiver) == "$initial" && $(live_parent) == "$parent_uid" ]]
}
assert_idle
sleep 17
assert_idle
kubectl --request-timeout=100s -n "$system" wait "job/$job" --for=condition=Complete --timeout=90s
[[ $(live_receiver) == "$initial" && $(live_parent) == "$parent_uid" ]]
check_incumbent
echo "Verified released receiver $job on the exact node and retained storage: no discovery, reads, spool ownership, or cursor update; incumbent ownership preserved."
