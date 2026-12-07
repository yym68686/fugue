#!/usr/bin/env bash
# Verify exactly one synthetic volume. No shell access to a tenant Pod,
# existing volume mutation, new storage class or file service is authorized.
set -euo pipefail
config=${1:?node file volume fixture declaration required}
[[ $# == 1 ]]
kube() { kubectl --request-timeout=8s "$@"; }
run=$(jq -er '.run | numbers | select(.==floor and .>=1 and .<=999)' "$config")
node=$(jq -er '.node | strings | select(test("^[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?$"))' "$config")
node_uid=$(jq -er '.nodeUID | strings | select(test("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$"))' "$config")
class=$(jq -er '.storageClass | strings | select(test("^fugue-[a-z0-9-]{1,30}$"))' "$config")
image=$(jq -er '.image | strings | select(test("^docker[.]io/rancher/mirrored-library-busybox@sha256:[a-f0-9]{64}$"))' "$config")
jq -e --arg node "$node" --arg uid "$node_uid" --arg class "$class" --arg image "$image" --argjson run "$run" '
  .=={schema:"fugue-node-file-volume-fixture/v1",run:$run,node:$node,nodeUID:$uid,storageClass:$class,image:$image}' "$config" >/dev/null
ns="fugue-node-file-fixture-$run"
owner=exclusive-volume-owner
contender="$owner-contender"
check_node() {
  kube get "node/$node" -o json | jq -e --arg uid "$node_uid" --arg node "$node" '
    .metadata.uid==$uid and .metadata.deletionTimestamp==null and .spec.unschedulable!=true and
    .metadata.labels["kubernetes.io/hostname"]==$node and .metadata.labels["fugue.io/node-mode"]=="managed-owned" and
    .metadata.labels["fugue.io/shared-pool"]=="internal" and
    any(.status.conditions[]; .type=="Ready" and .status=="True") and
    any(.status.conditions[]; .type=="DiskPressure" and .status=="False")' >/dev/null
}
check_node
kube get "storageclass/$class" -o json | jq -e '
  .metadata.deletionTimestamp==null and .provisioner=="driver.longhorn.io" and
  .reclaimPolicy=="Delete" and .volumeBindingMode=="WaitForFirstConsumer" and
  .parameters.numberOfReplicas=="1" and .parameters.fsType=="ext4"' >/dev/null
kube get "csinode/$node" -o json | jq -e 'any(.spec.drivers[]; .name=="driver.longhorn.io")' >/dev/null
kube get csidriver/driver.longhorn.io -o json | jq -e '
  .metadata.deletionTimestamp==null and .spec.attachRequired==true and
  .spec.volumeLifecycleModes==["Persistent"]' >/dev/null
kube -n longhorn-system get "nodes.longhorn.io/$node" -o json | jq -e '
  .metadata.deletionTimestamp==null and .spec.allowScheduling==true and
  any(.status.conditions[]; .type=="Ready" and .status=="True") and
  any(.status.diskStatus[]; .storageAvailable>1073741824 and
    any(.conditions[]; .type=="Schedulable" and .status=="True"))' >/dev/null

# Only create the fresh namespace for this declaration. Replaying an old run
# cannot attach to a previously existing PVC or namespace.
namespace=$(jq -nc --arg ns "$ns" --arg run "$run" '
  {apiVersion:"v1",kind:"Namespace",metadata:{name:$ns,labels:{
    "fugue.pro/node-file-volume-fixture":$run,"pod-security.kubernetes.io/enforce":"restricted"}}}')
kube create --dry-run=server -f - -o name <<<"$namespace" >/dev/null
created=$(kube create -f - -o json <<<"$namespace")
ns_uid=$(jq -er --arg ns "$ns" --arg run "$run" '
  select(.metadata.name==$ns and .metadata.labels["fugue.pro/node-file-volume-fixture"]==$run and
    .metadata.labels["pod-security.kubernetes.io/enforce"]=="restricted") |
  .metadata.uid | select(test("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$"))' <<<"$created")

job_uid= pvc_uid= pv=
fixture_pv() {
  kube -n "$ns" get "pvc/$owner" --ignore-not-found -o json |
    jq -r --arg job "$job_uid" --arg claim "$pvc_uid" --arg class "$class" '
      if .spec.storageClassName==$class and .spec.accessModes==["ReadWriteOncePod"] and
         any(.metadata.ownerReferences[]?; .kind=="Job" and .uid==$job) and
         ($claim=="" or .metadata.uid==$claim) then
        if (.spec.volumeName//"")=="" then empty
        else .spec.volumeName | if test("^pvc-[a-f0-9-]{36}$") then . else error("unexpected volume name") end
        end
      else error("could not verify synthetic claim identity") end'
}
cleanup() {
  local rc=$? body volume observed
  trap - EXIT
  if (( rc != 0 )); then kube -n "$ns" get pod,pvc -o wide >&2 || true; fi
  if observed=$(fixture_pv); then
    if [[ -z "$pv" ]]; then pv=$observed; fi
    if [[ -n "$observed" && "$pv" != "$observed" ]]; then
      echo 'Synthetic claim changed its bound volume during verification.' >&2
      rc=1
    fi
  else
    echo 'Could not verify the synthetic claim before cleanup.' >&2
    rc=1
  fi
  body=$(jq -nc --arg uid "$ns_uid" '{apiVersion:"v1",kind:"DeleteOptions",preconditions:{uid:$uid}}')
  if ! kube delete --raw "/api/v1/namespaces/$ns" -f - <<<"$body" >/dev/null ||
    ! kubectl --request-timeout=80s wait --for=delete "namespace/$ns" --timeout=70s; then
    echo 'UID-bound synthetic file fixture namespace cleanup did not converge.' >&2
    exit 1
  fi
  for volume in "$pv" "$observed"; do
    [[ -n "$volume" ]] || continue
    if ! kubectl --request-timeout=75s wait --for=delete "pv/$volume" --timeout=65s; then
      echo 'Synthetic Longhorn volume did not reclaim after namespace removal.' >&2
      exit 1
    fi
    [[ "$pv" != "$observed" ]] || break
  done
  echo 'Synthetic file fixture namespace cleanup verified; any identified PVs have reclaimed.'
  exit "$rc"
}
trap cleanup EXIT
render() {
  jq -nc --arg kind "$1" --arg ns "$ns" --arg owner "$owner" --arg run "$run" \
    --arg node "$node" --arg nodeUID "$node_uid" --arg jobUID "$job_uid" \
    --arg class "$class" --arg image "$image" -f scripts/node_file_volume_fixture.jq
}
normalize() {
  jq -Sc 'del(.status,.metadata.uid,.metadata.resourceVersion,.metadata.generation,.metadata.creationTimestamp,
    .metadata.managedFields,.spec.selector,.spec.template.metadata.creationTimestamp,
    .metadata.labels["batch.kubernetes.io/controller-uid"],.metadata.labels["controller-uid"],
    .metadata.labels["batch.kubernetes.io/job-name"],.metadata.labels["job-name"],
    .spec.template.metadata.labels["batch.kubernetes.io/controller-uid"],.spec.template.metadata.labels["controller-uid"],
    .spec.template.metadata.labels["batch.kubernetes.io/job-name"],.spec.template.metadata.labels["job-name"])'
}
create_exact() {
  local object expected live
  object=$(render "$1")
  expected=$(kube create --dry-run=server -f - -o json <<<"$object" | normalize)
  live=$(kube create -f - -o json <<<"$object")
  if [[ $(normalize <<<"$live") != "$expected" ]]; then
    echo "Created fixture object differs from its server dry run." >&2
    return 1
  fi
  printf '%s\n' "$live"
}
create_exact policy >/dev/null
job_uid=$(create_exact owner | jq -er '.metadata.uid')
pvc_uid=$(create_exact claim | jq -er --arg uid "$job_uid" '
  select(.metadata.ownerReferences[0].uid==$uid and .spec.accessModes==["ReadWriteOncePod"] and
    .spec.volumeName==null and .spec.dataSource==null and .spec.dataSourceRef==null) | .metadata.uid')
kubectl --request-timeout=150s -n "$ns" wait "pvc/$owner" --for=jsonpath='{.status.phase}'=Bound --timeout=140s
pv=$(kube -n "$ns" get "pvc/$owner" -o json | jq -er --arg uid "$pvc_uid" '
  select(.metadata.uid==$uid and .status.phase=="Bound" and .status.accessModes==["ReadWriteOncePod"]) |
  .spec.volumeName | select(test("^pvc-[a-f0-9-]+$"))')
volume=$(kube get "pv/$pv" -o json | jq -ce --arg ns "$ns" --arg name "$owner" --arg uid "$pvc_uid" --arg class "$class" '
  select(.status.phase=="Bound" and .metadata.deletionTimestamp==null and .spec.storageClassName==$class and
  .spec.persistentVolumeReclaimPolicy=="Delete" and .spec.volumeMode=="Filesystem" and
  .spec.accessModes==["ReadWriteOncePod"] and .spec.csi.driver=="driver.longhorn.io" and
  .spec.claimRef.namespace==$ns and .spec.claimRef.name==$name and .spec.claimRef.uid==$uid) |
  {uid:(.metadata.uid | strings | select(length>0)), handle:(.spec.csi.volumeHandle | strings | select(test("^pvc-[a-f0-9-]+$")))}')
handle=$(jq -er .handle <<<"$volume")
[[ "$handle" == "$pv" ]]
attachment_hash=$(printf '%s' "${handle}driver.longhorn.io${node}" | sha256sum)
attachment="csi-${attachment_hash%% *}"

attached_volume() {
  local longhorn
  longhorn=$(kube -n longhorn-system get "volumes.longhorn.io/$handle" -o json |
    jq -er --arg node "$node" '
      select(.metadata.deletionTimestamp==null and .spec.nodeID==$node and
        .status.currentNodeID==$node and .status.state=="attached" and .status.robustness=="healthy") |
      .metadata.uid | strings | select(length>0)') || return 1
  kube get "volumeattachment/$attachment" -o json |
    jq -ce --arg name "$attachment" --arg node "$node" --arg volume "$pv" --arg longhorn "$longhorn" '
      select(.metadata.name==$name and .metadata.deletionTimestamp==null and
        .spec.attacher=="driver.longhorn.io" and .spec.nodeName==$node and
        .spec.source=={persistentVolumeName:$volume} and .status.attached==true and
        .status.attachError==null and .status.detachError==null) |
      {uid:(.metadata.uid | strings | select(length>0)), longhornUID:$longhorn}'
}

kubectl --request-timeout=95s -n "$ns" wait pod -l "batch.kubernetes.io/controller-uid=$job_uid" --for=condition=Ready --timeout=85s
ready_owner() {
  kube -n "$ns" get pods -l "batch.kubernetes.io/controller-uid=$job_uid" -o json |
    jq -er --arg node "$node" --arg uid "$job_uid" --arg image "$image" --arg claim "$owner" '
    .items | select(length==1) | .[0] |
    select(.metadata.deletionTimestamp==null and .spec.nodeName==$node and .status.phase=="Running" and
      .spec.automountServiceAccountToken==false and .spec.volumes==[{name:"fixture",persistentVolumeClaim:{claimName:$claim}}] and
      any(.metadata.ownerReferences[]; .kind=="Job" and .uid==$uid and .controller) and
      any(.status.containerStatuses[]; .name=="probe" and .ready and .restartCount==0 and .imageID==$image)) |
    .metadata.uid'
}
pod_uid=$(ready_owner)
initial_attachment=$(attached_volume)
contender_uid=$(create_exact contender | jq -er '.metadata.uid')
for ((attempt=0; attempt<20; attempt++)); do
  status=$(kube -n "$ns" get pods -l "batch.kubernetes.io/controller-uid=$contender_uid" -o json |
    jq -er --arg uid "$contender_uid" --arg node "$node" --arg claim "$owner" '
      if .items==[] then "waiting" else
        (.items | select(length==1) | .[0]) |
        if .metadata.deletionTimestamp!=null or (.spec.nodeName//"")!="" or .status.phase!="Pending" or
          .spec.nodeSelector["kubernetes.io/hostname"]!=$node or
          .spec.volumes!=[{name:"fixture",persistentVolumeClaim:{claimName:$claim}}] or
          (any(.metadata.ownerReferences[]; .kind=="Job" and .uid==$uid and .controller)|not)
        then "unexpected"
        elif any(.status.conditions[]?; .type=="PodScheduled" and .status=="False" and .reason=="Unschedulable" and
          (.message | test("ReadWriteOncePod|already in use by a Pod";"i"))) then "exclusive"
        else "waiting" end
      end')
  if [[ "$status" == exclusive ]]; then
    [[ $(ready_owner) == "$pod_uid" ]]
    [[ $(attached_volume) == "$initial_attachment" ]]
    kube get "pv/$pv" -o json | jq -e --argjson volume "$volume" --arg claim "$pvc_uid" '
      .metadata.uid==$volume.uid and .metadata.deletionTimestamp==null and .status.phase=="Bound" and
      .spec.csi.volumeHandle==$volume.handle and .spec.claimRef.uid==$claim' >/dev/null
    check_node
    kube get "namespace/$ns" -o json | jq -e --arg uid "$ns_uid" '.metadata.uid==$uid and .metadata.deletionTimestamp==null' >/dev/null
    echo "ReadWriteOncePod and CSI attachment verified: the exact synthetic writer, VolumeAttachment and Longhorn volume stayed bound to the declared node while the same-node contender was refused."
    exit 0
  fi
  if [[ "$status" == unexpected ]]; then
    echo "Contender was bound or the synthetic Pod identity changed; storage exclusivity did not pass." >&2
    exit 1
  fi
  sleep 2
done
echo "No explicit ReadWriteOncePod scheduling denial was observed." >&2
exit 1
