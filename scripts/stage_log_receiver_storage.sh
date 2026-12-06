#!/usr/bin/env bash
# Create and verify only an unselected log receiver volume. No collector,
# CRI log mount, Lease, service account credentials, or traffic activation.
set -euo pipefail
config=${1:?log receiver storage declaration required}
[[ "$#" == 1 ]]
ns=fugue-system
label=fugue.pro/log-receiver-storage-probe
name=$(jq -er '.name | strings | select(test("^fugue-telemetry-log-receiver-[a-z0-9-]{1,18}$"))' "$config")
node=$(jq -er '.node | strings | select(test("^[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?$"))' "$config")
node_uid=$(jq -er '.nodeUID | strings | select(test("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$"))' "$config")
class=$(jq -er '.storageClass | strings | select(test("^fugue-log-checkpoints-[a-z0-9-]{1,30}$"))' "$config")
image=$(jq -er '.probeImage | strings | select(test("^docker\\.io/rancher/mirrored-library-busybox@sha256:[a-f0-9]{64}$"))' "$config")
jq -e '.schema == "fugue-log-receiver-storage/v1" and (keys|length == 6)' "$config" >/dev/null
job="$name-probe"
kube() { kubectl --request-timeout=15s "$@"; }
kube get node "$node" -o json | jq -e --arg uid "$node_uid" --arg node "$node" '
  .metadata.uid == $uid and .metadata.deletionTimestamp == null and
  .metadata.labels["kubernetes.io/hostname"] == $node and .spec.unschedulable != true and
  any(.status.conditions[]; .type == "Ready" and .status == "True") and
  any(.status.conditions[]; .type == "DiskPressure" and .status == "False")' >/dev/null
kube -n kube-system get deploy local-path-provisioner -o json |
  jq -e '.status.readyReplicas >= 1 and .status.observedGeneration == .metadata.generation' >/dev/null

get_or_create() {
  local kind=$1 resource=$2 spec=$3 live
  live=$(kube -n "$ns" get "$kind" "$resource" -o json --ignore-not-found)
  if [[ -n "$live" ]]; then
    printf '%s\n' "$live"
  else
    printf '%s\n' "$spec" | kube create --dry-run=server -f - -o name >/dev/null
    printf '%s\n' "$spec" | kube create -f - -o json
  fi
}

class_spec=$(jq -nc --arg name "$class" --arg k "$label" '
  {apiVersion:"storage.k8s.io/v1",kind:"StorageClass",metadata:{name:$name,labels:{($k):"true"},
   annotations:{defaultVolumeType:"local"}},provisioner:"rancher.io/local-path",
   reclaimPolicy:"Retain",volumeBindingMode:"WaitForFirstConsumer"}')
get_or_create storageclass "$class" "$class_spec" | jq -e --arg k "$label" '
  .metadata.deletionTimestamp == null and .metadata.labels[$k] == "true" and
  .metadata.annotations.defaultVolumeType == "local" and
  .metadata.annotations["storageclass.kubernetes.io/is-default-class"] != "true" and
  .provisioner == "rancher.io/local-path" and .reclaimPolicy == "Retain" and
  .volumeBindingMode == "WaitForFirstConsumer" and
  ((.parameters//{})|length)==0 and ((.mountOptions//[])|length)==0 and .allowVolumeExpansion != true' >/dev/null

pvc_spec=$(jq -nc --arg name "$name" --arg ns "$ns" --arg class "$class" --arg k "$label" --arg uid "$node_uid" '
  {apiVersion:"v1",kind:"PersistentVolumeClaim",metadata:{name:$name,namespace:$ns,
    labels:{($k):"true"},annotations:{"fugue.pro/storage-node-uid":$uid}},
    spec:{storageClassName:$class,accessModes:["ReadWriteOnce"],volumeMode:"Filesystem",
      resources:{requests:{storage:"1Gi"}}}}')
pvc=$(get_or_create pvc "$name" "$pvc_spec")
pvc_uid=$(jq -er --arg k "$label" --arg class "$class" --arg uid "$node_uid" --arg node "$node" '
  select(.metadata.deletionTimestamp == null and .metadata.labels[$k] == "true" and
    .metadata.annotations["fugue.pro/storage-node-uid"] == $uid and .spec.storageClassName == $class and
    .spec.volumeMode == "Filesystem" and .spec.accessModes == ["ReadWriteOnce"] and
    .spec.resources.requests.storage == "1Gi" and .spec.dataSource == null and .spec.dataSourceRef == null and
    .spec.selector == null and ((.metadata.annotations["volume.kubernetes.io/selected-node"]//$node) == $node))
  | .metadata.uid | strings | select(length>0)' <<<"$pvc")

probe='umask 077
work=$(mktemp -d /checkpoint/.volume-probe.XXXXXXXX)
trap '\''rm -f -- "$work/before" "$work/after"; rmdir -- "$work"'\'' EXIT
printf %s fugue-storage-probe > "$work/before"
sync "$work/before"
mv "$work/before" "$work/after"
sync "$work/after"
test "$(head -n 1 "$work/after")" = fugue-storage-probe'
job_spec=$(jq -nc --arg name "$name" --arg job "$job" --arg ns "$ns" --arg node "$node" --arg uid "$pvc_uid" \
  --arg k "$label" --arg image "$image" --arg probe "$probe" '
  {apiVersion:"batch/v1",kind:"Job",metadata:{name:$job,namespace:$ns,labels:{($k):"true"},
    annotations:{"fugue.pro/storage-pvc-uid":$uid}},spec:{backoffLimit:0,activeDeadlineSeconds:180,
    template:{metadata:{labels:{($k):"true"}},spec:{automountServiceAccountToken:false,
      restartPolicy:"Never",nodeSelector:{"kubernetes.io/hostname":$node},
      securityContext:{seccompProfile:{type:"RuntimeDefault"}},
      containers:[{name:"probe",image:$image,imagePullPolicy:"IfNotPresent",command:["/bin/sh","-ec",$probe],
        securityContext:{allowPrivilegeEscalation:false,readOnlyRootFilesystem:true,capabilities:{drop:["ALL"]}},
        resources:{requests:{cpu:"10m",memory:"8Mi"},limits:{cpu:"100m",memory:"16Mi"}},
        volumeMounts:[{name:"checkpoint",mountPath:"/checkpoint"}]}],
      volumes:[{name:"checkpoint",persistentVolumeClaim:{claimName:$name}}]}}}}')
get_or_create job "$job" "$job_spec" | jq -e --argjson spec "$job_spec" --arg uid "$pvc_uid" --arg k "$label" '
  .metadata.deletionTimestamp == null and .metadata.labels[$k] == "true" and
  .metadata.annotations["fugue.pro/storage-pvc-uid"] == $uid and
  .spec.template.metadata.labels[$k] == "true" and
  .spec.template.spec.automountServiceAccountToken == false and .spec.template.spec.hostNetwork != true and
  ((.spec.template.spec.initContainers//[])|length)==0 and
  .spec.template.spec.nodeSelector == $spec.spec.template.spec.nodeSelector and
  .spec.template.spec.volumes == $spec.spec.template.spec.volumes and
  (.spec.template.spec.containers|length)==1 and
  (.spec.template.spec.containers[0] | {image,command,volumeMounts,securityContext}) ==
    ($spec.spec.template.spec.containers[0] | {image,command,volumeMounts,securityContext})' >/dev/null
kubectl --request-timeout=210s -n "$ns" wait "job/$job" --for=condition=Complete --timeout=200s

pv=$(kube -n "$ns" get pvc "$name" -o json | jq -er --arg uid "$pvc_uid" '
  select(.status.phase == "Bound" and .metadata.uid == $uid) | .spec.volumeName | strings | select(test("^pvc-[a-f0-9-]+$"))')
kube get pv "$pv" -o json | jq -e --arg node "$node" --arg ns "$ns" --arg name "$name" --arg uid "$pvc_uid" --arg class "$class" '
  .status.phase == "Bound" and .metadata.deletionTimestamp == null and .spec.storageClassName == $class and
  .spec.claimRef.uid == $uid and .spec.claimRef.namespace == $ns and .spec.claimRef.name == $name and
  .spec.persistentVolumeReclaimPolicy == "Retain" and .spec.hostPath == null and
  (.spec.local.path | type == "string" and startswith("/var/lib/rancher/k3s/storage/")) and
  .spec.nodeAffinity.required.nodeSelectorTerms == [{matchExpressions:
    [{key:"kubernetes.io/hostname",operator:"In",values:[$node]}]}]' >/dev/null
kube get node "$node" -o json | jq -e --arg uid "$node_uid" '
  .metadata.uid == $uid and .metadata.deletionTimestamp == null and
  any(.status.conditions[]; .type == "Ready" and .status == "True")' >/dev/null
echo "Retained checkpoint volume mounted and verified for $name on $node. No collector or source was selected."
