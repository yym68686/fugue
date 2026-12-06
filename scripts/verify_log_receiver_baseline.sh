#!/usr/bin/env bash
# Baseline only: emit harmless markers and verify the incumbent delivers them.
# An optional read-only probe opens only the exact synthetic Pod's CRI file.
# Never mounts a cursor volume, alters a Lease, or reads arbitrary streams.
set -euo pipefail
manifest=${1:?baseline declaration required}
canary=${2:?canary declaration required}
storage=${3:?storage declaration required}
[[ $# == 3 ]]
kube() { kubectl --request-timeout=8s "$@"; }
ns=$(jq -er '.namespace | strings | select(test("^fg-fugue-log-receiver-canary-[0-9]{2}$"))' "$canary")
receiver=$(jq -er '.name | strings | select(test("^fugue-telemetry-log-receiver-[a-z0-9-]{1,18}$"))' "$storage")
[[ $(jq -er .receiver "$canary") == "$receiver" ]]
node=$(jq -er '.node | strings | select(length <= 63 and test("^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$"))' "$storage")
node_uid=$(jq -er '.nodeUID | strings | select(test("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$"))' "$storage")
image=$(jq -er '.probeImage | strings | select(test("^docker\\.io/rancher/mirrored-library-busybox@sha256:[a-f0-9]{64}$"))' "$storage")
run=$(jq -er '.run | numbers | select(. == floor and . >= 1 and . <= 999)' "$manifest")
probe_cri=$(jq -r 'if has("probeCRI") then .probeCRI else false end' "$manifest")
jq -e --arg ns "$ns" --arg receiver "$receiver" --argjson run "$run" '
  {schema:"fugue-log-receiver-baseline/v1",namespace:$ns,receiver:$receiver,run:$run} as $base |
  . == $base or . == ($base + {probeCRI:true})' "$manifest" >/dev/null

system=fugue-system
parent=fugue-fugue-telemetry-agent-log-cursors
loki=fugue-fugue-observability-loki
label=fugue.pro/log-baseline
job="log-baseline-$run"
check_owners() {
  if ! kube -n "$system" get lease "$receiver" -o json | jq -e --arg uid "$node_uid" '
    .metadata.deletionTimestamp == null and .spec == {holderIdentity:""} and
    .metadata.annotations == {"fugue.pro/log-receiver-node-uid":$uid}' >/dev/null; then
    echo "Receiver Lease is not explicitly unowned and unused." >&2
    return 1
  fi
  kube -n "$system" get lease "$parent" -o json | jq -er '
    select(.metadata.deletionTimestamp == null and (.spec.holderIdentity | length>0) and
      (.metadata.annotations["fugue.pro/log-checkpoint-pointer"] | length>0)) | .metadata.uid'
}
owner_uid=$(check_owners)
kube get node "$node" -o json | jq -e --arg uid "$node_uid" --arg node "$node" '
  .metadata.uid == $uid and .metadata.deletionTimestamp == null and .spec.unschedulable != true and
  .metadata.labels["kubernetes.io/hostname"] == $node and
  any(.status.conditions[]; .type == "Ready" and .status == "True")' >/dev/null
kube get namespace "$ns" -o json | jq -e '
  .metadata.deletionTimestamp == null and .status.phase == "Active" and
  .metadata.labels["fugue.pro/log-receiver-canary"] == "true" and
  .metadata.labels["pod-security.kubernetes.io/enforce"] == "restricted"' >/dev/null
kube -n "$system" get service "$loki" -o json | jq -e '
  .spec.type == "ClusterIP" and ((.spec.externalIPs // []) | length) == 0 and
  any(.spec.ports[]; .name == "http" and .port == 3100)' >/dev/null

# One immutable selector and a Pod UID in the marker prevent historical
# lines, replaced Pods, and records from outside this cohort passing the run.
command='i=1; while [ "$i" -le 16 ]; do
  printf "fugue-log-baseline %s %02d\n" "$POD_UID" "$i"
  i=$((i+1)); sleep 3
done'
objects=$(jq -nc --arg ns "$ns" --arg name "$job" --arg k "$label" --arg node "$node" --arg uid "$node_uid" \
  --arg image "$image" --arg command "$command" '
  {apiVersion:"networking.k8s.io/v1",kind:"NetworkPolicy",metadata:{namespace:$ns,name:$name},
   spec:{podSelector:{matchLabels:{($k):$name}},policyTypes:["Ingress","Egress"]}},
  {apiVersion:"batch/v1",kind:"Job",metadata:{name:$name,namespace:$ns,annotations:{"fugue.pro/node-uid":$uid}},
   spec:{backoffLimit:0,activeDeadlineSeconds:150,ttlSecondsAfterFinished:3600,
    template:{metadata:{labels:{($k):$name}},spec:{automountServiceAccountToken:false,enableServiceLinks:false,
      restartPolicy:"Never",nodeSelector:{"kubernetes.io/hostname":$node},
      securityContext:{runAsUser:65532,runAsGroup:65532,runAsNonRoot:true,seccompProfile:{type:"RuntimeDefault"}},
      containers:[{name:"marker",image:$image,command:["/bin/sh","-ec",$command],
        env:[{name:"POD_UID",valueFrom:{fieldRef:{fieldPath:"metadata.uid"}}}],
        securityContext:{allowPrivilegeEscalation:false,readOnlyRootFilesystem:true,capabilities:{drop:["ALL"]}},
        resources:{requests:{cpu:"5m",memory:"4Mi"},limits:{cpu:"25m",memory:"16Mi"}}}]}}}}')

normalize() {
  jq -Sc 'del(.status,.metadata.name,.metadata.generateName,.metadata.uid,.metadata.resourceVersion,.metadata.generation,.metadata.creationTimestamp,
    .metadata.managedFields,.spec.selector,.spec.template.metadata.creationTimestamp,
    .metadata.labels["batch.kubernetes.io/controller-uid"],.metadata.labels["controller-uid"],
    .metadata.labels["batch.kubernetes.io/job-name"],.metadata.labels["job-name"],
    .spec.template.metadata.labels["batch.kubernetes.io/controller-uid"],.spec.template.metadata.labels["controller-uid"],
    .spec.template.metadata.labels["batch.kubernetes.io/job-name"],.spec.template.metadata.labels["job-name"]) |
    if .metadata.labels == {} then del(.metadata.labels) else . end'
}
while IFS= read -r obj; do
  kind=$(jq -er '.kind | ascii_downcase' <<<"$obj")
  dry_run=$(jq -c 'del(.metadata.name) | .metadata.generateName = "log-baseline-validation-"' <<<"$obj")
  expected=$(kube create --dry-run=server -f - -o json <<<"$dry_run" | normalize)
  current=$(kube -n "$ns" get "$kind/$job" -o json --ignore-not-found)
  if [[ -z "$current" ]]; then current=$(kube create -f - -o json <<<"$obj"); fi
  jq -e --arg name "$job" '.metadata.name == $name and .metadata.deletionTimestamp == null' <<<"$current" >/dev/null
  if [[ $(normalize <<<"$current") != "$expected" ]]; then
    echo "Existing $kind/$job does not match its declared isolated baseline." >&2
    exit 1
  fi
done <<<"$objects"

job_uid=$(jq -er '.metadata.uid as $uid | select(.spec.selector == {matchLabels:{"batch.kubernetes.io/controller-uid":$uid}} and
  .spec.template.metadata.labels["batch.kubernetes.io/controller-uid"]==$uid) | $uid' <<<"$current")
kubectl --request-timeout=160s -n "$ns" wait "job/$job" --for=condition=Complete --timeout=150s
pod=$(kube -n "$ns" get pods -l "$label=$job" -o json | jq -ce --arg job_uid "$job_uid" --arg node "$node" '
  .items | select(length==1) | .[0] | select(.metadata.deletionTimestamp == null and .spec.nodeName == $node and
    .status.phase == "Succeeded" and any(.metadata.ownerReferences[]; .kind=="Job" and .controller and .uid==$job_uid))')
pod_uid=$(jq -er '.metadata.uid | select(test("^[a-f0-9-]+$"))' <<<"$pod")
pod_name=$(jq -er '.metadata.name | select(test("^log-baseline-[a-z0-9-]+$"))' <<<"$pod")
since=$(jq -er '.status.startTime | fromdateiso8601 | tostring' <<<"$pod")
source="kubernetes://$ns/$pod_name/marker"
query=$(jq -rn --arg ns "$ns" --arg pod "$pod_name" --arg uid "$pod_uid" '
  "{namespace=\"\($ns)\",pod=\"\($pod)\",container=\"marker\"} |= \"fugue-log-baseline \($uid) \"" | @uri')
url="/api/v1/namespaces/$system/services/http:$loki:http/proxy/loki/api/v1/query_range?query=$query&start=${since}000000000&limit=256"

probe_cri_file() {
  # CRI paths are kubelet-owned and are derived solely from this release's
  # immutable, synthetic Job + Pod identities. No other directory is mounted.
  [[ "$pod_uid" =~ ^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$ ]] || return 1
  jq -e '.status.containerStatuses | length==1 and .[0].name=="marker" and
    .[0].restartCount==0 and .[0].state.terminated.exitCode==0' <<<"$pod" >/dev/null || return 1
  local hostlog probe key objects expected object kind dry_run code current
  hostlog="/var/log/pods/${ns}_${pod_name}_${pod_uid}/marker"
  probe="$receiver-cri-$run"
  key=fugue.pro/log-cri-baseline
  code='test -f /input/0.log && test ! -L /input/0.log
    awk -v uid="$POD_UID" '"'"'
      $2=="stdout" && $3=="F" && $4=="fugue-log-baseline" && $5==uid && $6 ~ /^(0[1-9]|1[0-6])$/ && NF==6 {
        if (++seen[$6] != 1) bad=1
        total++
      }
      END {exit !(total==16 && !bad)}
    '"'"' /input/0.log'
  objects=$(jq -nc --arg ns "$system" --arg name "$probe" --arg key "$key" --arg node "$node" --arg nodeUID "$node_uid" \
    --arg image "$image" --arg code "$code" --arg uid "$pod_uid" --arg path "$hostlog" '
    {apiVersion:"networking.k8s.io/v1",kind:"NetworkPolicy",metadata:{namespace:$ns,name:$name},
     spec:{podSelector:{matchLabels:{($key):$name}},policyTypes:["Ingress","Egress"]}},
    {apiVersion:"batch/v1",kind:"Job",metadata:{name:$name,namespace:$ns,annotations:{"fugue.pro/node-uid":$nodeUID,
      "fugue.pro/log-probe-source-pod-uid":$uid}},
     spec:{backoffLimit:0,activeDeadlineSeconds:90,ttlSecondsAfterFinished:3600,
      template:{metadata:{labels:{($key):$name}},spec:{automountServiceAccountToken:false,enableServiceLinks:false,
        restartPolicy:"Never",nodeSelector:{"kubernetes.io/hostname":$node},
        securityContext:{seccompProfile:{type:"RuntimeDefault"}},
        volumes:[{name:"source",hostPath:{path:$path,type:"Directory"}}],
        containers:[{name:"check",image:$image,command:["/bin/sh","-ec",$code],env:[{name:"POD_UID",value:$uid}],
          volumeMounts:[{name:"source",mountPath:"/input",readOnly:true}],
          securityContext:{runAsUser:0,runAsGroup:0,allowPrivilegeEscalation:false,
            readOnlyRootFilesystem:true,capabilities:{drop:["ALL"]}},
          resources:{requests:{cpu:"5m",memory:"4Mi"},limits:{cpu:"25m",memory:"16Mi"}}}]}}}}') || return 1
  # Verify the actual admission form; create the no-network policy first.
  while IFS= read -r object; do
    kind=$(jq -er '.kind | ascii_downcase' <<<"$object") || return 1
    dry_run=$(jq -c 'del(.metadata.name) | .metadata.generateName = "log-cri-validation-"' <<<"$object") || return 1
    expected=$(kube create --dry-run=server -f - -o json <<<"$dry_run" | normalize) || return 1
    current=$(kube -n "$system" get "$kind/$probe" -o json --ignore-not-found) || return 1
    if [[ -z "$current" ]]; then current=$(kube create -f - -o json <<<"$object") || return 1; fi
    jq -e --arg name "$probe" '.metadata.name==$name and .metadata.deletionTimestamp==null' <<<"$current" >/dev/null || return 1
    [[ $(normalize <<<"$current") == "$expected" ]] || return 1
  done <<<"$objects"
  kubectl --request-timeout=100s -n "$system" wait "job/$probe" --for=condition=Complete --timeout=90s || return 1
  local job_uid
  job_uid=$(jq -er '.metadata.uid' <<<"$current") || return 1
  kube -n "$system" get pods -l "$key=$probe" -o json |
    jq -e --arg uid "$job_uid" --arg node "$node" '
      (.items|length)==1 and (.items[0] |
       .spec.nodeName==$node and .status.phase=="Succeeded" and
       any(.metadata.ownerReferences[]; .kind=="Job" and .controller and .uid==$uid))' >/dev/null || return 1
  kube get "node/$node" -o json | jq -e --arg uid "$node_uid" '.metadata.uid==$uid and .metadata.deletionTimestamp==null' >/dev/null || return 1
  echo "Exact synthetic Pod CRI directory delivered all 16 records to a tokenless, read-only probe."
}

for ((attempt=0; attempt<24; attempt++)); do
  if kube get --raw "$url" | jq -e --arg uid "$pod_uid" --arg source "$source" '
    .status == "success" and ([.data.result[].values[][1] | fromjson | select(.source==$source) |
    .message | capture("^fugue-log-baseline " + $uid + " (?<n>[0-9]{2})$").n | tonumber] |
    unique) == [range(1;17)]' >/dev/null; then
    if [[ "$probe_cri" == true ]] && ! probe_cri_file; then
      echo "The scoped CRI probe did not prove the synthetic records; no ownership changed." >&2
      exit 1
    fi
    final_owner_uid=$(check_owners)
    [[ "$final_owner_uid" == "$owner_uid" ]]
    echo "Incumbent delivered all 16 synthetic records for $ns/$job; receiver remains inactive."
    exit 0
  fi
  if (( attempt < 23 )); then sleep 5; fi
done
echo "Loki did not prove complete delivery for $ns/$job; no ownership changed." >&2
exit 1
