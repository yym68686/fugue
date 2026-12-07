#!/usr/bin/env bash
# Synthetic transfer only. No live checkpoint, log directory, Lease or API
# credential is exposed to the courier. Do not use this as a handoff receipt.
set -euo pipefail
umask 077
[[ $# == 1 ]]
config=$1
kube() { kubectl --request-timeout=10s "$@"; }
jq -e '
  keys==["image","receiver","run","schema","source","sourceCommit"] and
  .schema=="fugue-log-courier-probe/v1" and
  (.run|type=="number" and .==floor and .>=1 and .<=999) and
  (.sourceCommit|test("^[a-f0-9]{40}$")) and
  (.image|test("^ghcr[.]io/yym68686/fugue-telemetry-agent@sha256:[a-f0-9]{64}$")) and
  .source.name!=.receiver.name and .source.uid!=.receiver.uid and
  all(.source,.receiver; keys==["name","uid"] and
    (.name|test("^[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?$")) and
    (.uid|test("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$")))' "$config" >/dev/null
run=$(jq -er .run "$config")
revision=$(jq -er .sourceCommit "$config")
image=$(jq -er .image "$config")
src=$(jq -er .source.name "$config")
dst=$(jq -er .receiver.name "$config")
ns="fugue-log-courier-probe-$run"
scope="fg-fugue-log-courier-probe-$run"

check_live() {
  kube get node "$src" "$dst" -o json | jq -e --slurpfile decl "$config" '
    .items|length==2 and all(.[]; . as $n |
      any($decl[0].source,$decl[0].receiver; .name==$n.metadata.name and .uid==$n.metadata.uid) and
      .metadata.deletionTimestamp==null and .spec.unschedulable!=true and
      .metadata.labels["kubernetes.io/hostname"]==.metadata.name and
      .metadata.labels["fugue.io/shared-pool"]=="internal" and
      .metadata.labels["fugue.io/node-mode"]=="managed-owned" and
      .metadata.labels["kubernetes.io/arch"]=="amd64" and
      all(.spec.taints[]?; .effect!="NoSchedule" and .effect!="NoExecute") and
      any(.status.conditions[]; .type=="Ready" and .status=="True") and
      any(.status.conditions[]; .type=="DiskPressure" and .status=="False") and
      any(.status.conditions[]; .type=="MemoryPressure" and .status=="False"))' >/dev/null
  kube -n fugue-system get deploy/fugue-fugue-telemetry-agent -o json |
    jq -e --arg src "$src" --arg rev "$revision" --arg image "$image" '
      .metadata.deletionTimestamp==null and .metadata.generation==.status.observedGeneration and
      .spec.replicas==1 and .status.readyReplicas==1 and .status.updatedReplicas==1 and
      .spec.template.spec.nodeSelector["kubernetes.io/hostname"]==$src and
      .spec.template.metadata.annotations["fugue.pro/source-commit"]==$rev and
      any(.spec.template.spec.containers[]; .name=="telemetry-agent" and .image==$image)' >/dev/null
}
check_live
tmp=$(mktemp -d)
ns_uid=
cleanup() {
  local rc=$? body
  trap - EXIT
  if [[ -n "$ns_uid" ]]; then
    if (( rc != 0 )); then kube -n "$ns" get pods -o wide >&2 || true; fi
    body=$(jq -nc --arg uid "$ns_uid" '{apiVersion:"v1",kind:"DeleteOptions",preconditions:{uid:$uid}}')
    if ! kube delete --raw "/api/v1/namespaces/$ns" -f - <<<"$body" >/dev/null ||
       ! kubectl --request-timeout=65s wait --for=delete "namespace/$ns" --timeout=55s; then
      echo "Synthetic courier namespace cleanup did not converge." >&2
      rc=1
    fi
  fi
  for part in forward return; do
    for file in ca.crt ca.key serve.csr serve.crt serve.key serve.ext fetch.csr fetch.crt fetch.key fetch.ext; do
      if [[ -f "$tmp/$part/$file" ]]; then rm -- "$tmp/$part/$file"; fi
    done
    if [[ -d "$tmp/$part" ]]; then rmdir -- "$tmp/$part" || rc=1; fi
  done
  rmdir -- "$tmp" || rc=1
  exit "$rc"
}
trap cleanup EXIT
created=$(jq -nc --arg ns "$ns" --arg run "$run" '
  {apiVersion:"v1",kind:"Namespace",metadata:{name:$ns,labels:{"fugue.pro/log-courier-probe":$run,
    "pod-security.kubernetes.io/enforce":"restricted"}}}' | kube create -f - -o json)
ns_uid=$(jq -er --arg ns "$ns" --arg run "$run" '
  select(.metadata.name==$ns and .metadata.labels["fugue.pro/log-courier-probe"]==$run and
    .metadata.labels["pod-security.kubernetes.io/enforce"]=="restricted") |
  .metadata.uid | select(test("^[a-f0-9-]{36}$"))' <<<"$created")

serve_script='umask 077; file=$1; shift; mkdir -m 0700 /checkpoint/cursor
  cp "/fixture/$file" "/checkpoint/cursor/$file"
  chmod 0600 "/checkpoint/cursor/$file"
  exec /usr/local/bin/fugue-telemetry-agent serve-log-checkpoint-capsule /checkpoint/cursor "${POD_IP}:19443" /peer "$@"'
fetch_script='umask 077; address=$1; file=$2; digest=$3; shift 3
  mkdir -m 0700 /checkpoint/cursor
  for attempt in 1 2 3 4 5; do
    if /usr/local/bin/fugue-telemetry-agent fetch-log-checkpoint-capsule /checkpoint/cursor "$address" /peer "$@"; then
      printf "%s  %s\n" "$digest" "/checkpoint/cursor/$file" | sha256sum -c - >/dev/null
      test "$(stat -c %a "/checkpoint/cursor/$file")" = 600
      exit 0
    fi
    sleep 2
  done
  exit 1'
create_objects() {
  local stage=$1 direction=$2 node=$3 address=$4 args=$5 objects
  objects=$(jq -nc --arg ns "$ns" --arg stage "$stage" --arg direction "$direction" --arg node "$node" \
    --arg address "$address" --arg image "$image" --argjson args "$args" \
    --arg serveScript "$serve_script" --arg fetchScript "$fetch_script" -f scripts/log_courier_probe_objects.jq)
  while IFS= read -r object; do
    kube create --dry-run=server -f - -o name <<<"$object" >/dev/null
    kube create -f - -o name <<<"$object" >/dev/null
  done < <(jq -c '.[]' <<<"$objects")
}
create_objects base forward "$src" '' '[]'

create_peer_pair() {
  local direction=$1 work="$tmp/$1" role other usage san
  mkdir "$work"
  openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -sha256 -days 1 \
    -subj '/CN=Fugue synthetic log courier' -addext basicConstraints=critical,CA:TRUE,pathlen:0 \
    -addext keyUsage=critical,keyCertSign -keyout "$work/ca.key" -out "$work/ca.crt" 2>/dev/null
  for role in serve fetch; do
    usage=serverAuth
    [[ "$role" != fetch ]] || usage=clientAuth
    san="$role-$direction.courier.invalid"
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -sha256 -subj "/CN=$san" \
      -keyout "$work/$role.key" -out "$work/$role.csr" 2>/dev/null
    printf 'subjectAltName=DNS:%s\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=%s\n' \
      "$san" "$usage" >"$work/$role.ext"
    openssl x509 -req -sha256 -days 1 -CA "$work/ca.crt" -CAkey "$work/ca.key" \
      -set_serial "0x$(openssl rand -hex 16)" -extfile "$work/$role.ext" \
      -in "$work/$role.csr" -out "$work/$role.crt" 2>/dev/null
    kube -n "$ns" create secret generic "$role-$direction" --dry-run=client -o json \
      --from-file="tls.crt=$work/$role.crt" --from-file="tls.key=$work/$role.key" --from-file="peer-ca.crt=$work/ca.crt" |
      jq -c '.immutable=true' | kube create -f - -o name >/dev/null
    rm -- "$work/$role.key"
  done
  rm -- "$work/ca.key"
}

pod_snapshot() {
  kube -n "$ns" get "pod/$1" -o json | jq -ce --arg node "$2" --arg image "$image" --arg expected "$1" '
    select(.metadata.deletionTimestamp==null and .metadata.name==$expected and
      .metadata.labels["fugue.pro/log-courier-probe"]==$expected and .spec.nodeName==$node and
      .spec.automountServiceAccountToken==false and .spec.hostNetwork!=true and
      (.spec.volumes|all(.[]; has("secret") or has("configMap") or has("emptyDir"))) and
      (.status.containerStatuses|length==1 and .[0].name=="courier" and .[0].restartCount==0 and .[0].imageID==$image)) |
    {uid:.metadata.uid,phase:.status.phase,ip:.status.podIP}'
}

digest() { openssl dgst -sha256 -r | awk '{print $1}'; }
transfer() {
  local direction=$1 sender=$2 receiver=$3 node_uid=$4 seed_uid progress pointer binding file capsule hash args state source_uid address
  seed_uid=$(openssl rand -hex 16)
  progress='{"v":1,"s":{}}'
  pointer="a:$(printf %s "$progress" | digest)"
  binding=$(jq -nc --arg uid "$seed_uid" --arg p "$pointer" --arg node "$receiver" --arg nodeUID "$node_uid" --arg scope "$scope" '
    {lease_uid:$uid,resource_version:"1",pointer:$p,node_name:$node,node_uid:$nodeUID,namespace_scope:$scope}')
  file="cohort-seed-$(printf %s "$binding" | digest).json"
  capsule=$(jq -nc --argjson binding "$binding" --argjson progress "$progress" '{version:1,binding:$binding,progress:$progress}')
  hash=$(printf %s "$capsule" | digest)
  create_peer_pair "$direction"
  kube -n "$ns" create configmap "serve-$direction" --from-literal="$file=$capsule" --dry-run=client -o json |
    jq -c '.immutable=true' | kube create -f - -o name >/dev/null
  args=$(jq -nc --arg file "$file" --arg d "$direction" --arg uid "$seed_uid" --arg p "$pointer" \
    --arg node "$receiver" --arg nodeUID "$node_uid" --arg scope "$scope" '
    [$file,("serve-"+$d+".courier.invalid"),("fetch-"+$d+".courier.invalid"),$uid,"1",$p,$node,$nodeUID,("--namespaces="+$scope)]')
  create_objects serve "$direction" "$sender" '' "$args"
  kubectl --request-timeout=70s -n "$ns" wait --for=condition=Ready "pod/serve-$direction" --timeout=60s
  state=$(pod_snapshot "serve-$direction" "$sender")
  source_uid=$(jq -er 'select(.phase=="Running") | .uid' <<<"$state")
  address=$(jq -er '.ip|select(test("^([0-9]{1,3}[.]){3}[0-9]{1,3}$"))|.+":19443"' <<<"$state")
  args=$(jq -c --arg hash "$hash" '.[0:1]+[$hash,.[2],.[1]]+.[3:]' <<<"$args")
  create_objects fetch "$direction" "$receiver" "$address" "$args"
  kubectl --request-timeout=75s -n "$ns" wait --for=jsonpath='{.status.phase}'=Succeeded "pod/fetch-$direction" --timeout=65s
  pod_snapshot "fetch-$direction" "$receiver" | jq -e '.phase=="Succeeded"' >/dev/null
  pod_snapshot "serve-$direction" "$sender" | jq -e --arg uid "$source_uid" '.uid==$uid' >/dev/null
  echo "Verified $direction synthetic cursor capsule over private mTLS between the declared nodes."
}

transfer forward "$src" "$dst" "$(jq -er .receiver.uid "$config")"
transfer return "$dst" "$src" "$(jq -er .source.uid "$config")"
check_live
