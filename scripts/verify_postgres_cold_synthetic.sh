#!/usr/bin/env bash
set -euo pipefail
[[ $# == 2 && -f "$2" && ! -L "$2" ]]
config=$1
binary=$2
[[ $(stat -c %s "$binary") -le 104857600 && -s "$binary" ]]
root=deploy/environments/production/cnpg-controller/release.json
image=$(jq -er '.candidateReceipt.baked_postgres_verification.postgres_base | strings | select(test("^ghcr[.]io/cloudnative-pg/postgresql:[a-z0-9.-]+@sha256:[a-f0-9]{64}$"))' "$root")
run=$(jq -er '.run | numbers | select(.==floor and .>=1 and .<=999)' "$config")
ns="fugue-cold-synthetic-$run"
jq -e 'keys==["run","schema","source","target"] and .schema=="fugue-cold-synthetic/v1" and .source.name!=.target.name and .source.uid!=.target.uid and
  all(.source,.target; keys==["name","uid"] and (.name|test("^[a-z0-9][a-z0-9.-]{0,61}[a-z0-9]$")) and
    (.uid|test("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$")))' "$config" >/dev/null
source=$(jq -er .source.name "$config")
target=$(jq -er .target.name "$config")
class=fugue-postgres-rwo
kube() { kubectl --request-timeout=10s "$@"; }
check_nodes() {
  kube get node "$source" "$target" -o json | jq -e --slurpfile config "$config" '
    .items | length==2 and all(.[]; . as $item |
      any($config[0].source, $config[0].target; .name==$item.metadata.name and .uid==$item.metadata.uid) and
      .metadata.deletionTimestamp==null and .spec.unschedulable!=true and
      .metadata.labels["kubernetes.io/hostname"]==.metadata.name and
      .metadata.labels["fugue.io/shared-pool"]=="internal" and .metadata.labels["fugue.io/node-mode"]=="managed-owned" and
      .metadata.labels["kubernetes.io/arch"]=="amd64" and
      ([.spec.taints[]?|select(.effect=="NoSchedule" or .effect=="NoExecute")]|length)==0 and
      any(.status.conditions[]; .type=="Ready" and .status=="True") and
      any(.status.conditions[]; .type=="DiskPressure" and .status=="False") and
      any(.status.conditions[]; .type=="MemoryPressure" and .status=="False"))' >/dev/null
}
check_nodes
kube get "storageclass/$class" -o json | jq -e '
  .metadata.deletionTimestamp==null and .provisioner=="local.csi.openebs.io" and
  .reclaimPolicy=="Delete" and .volumeBindingMode=="WaitForFirstConsumer" and
  .parameters=={storage:"lvm",volgroup:"fugue-vg"}' >/dev/null
kube get "csinode/$target" -o json | jq -e 'any(.spec.drivers[]; .name=="local.csi.openebs.io")' >/dev/null
kube get lvmnodes.local.openebs.io -A -o json | jq -e --arg target "$target" '
  [.items[]|select(.metadata.name==$target and .metadata.deletionTimestamp==null)] | length==1 and
  any(.[0].volumeGroups[]; .name=="fugue-vg" and .missingPvCount==0 and
    (.free|test("^[0-9]+Mi$")) and (.free|sub("Mi$";"")|tonumber)>=2048)' >/dev/null
v4='^([0-9]{1,3}[.]){3}[0-9]{1,3}$'
api=$(kube -n default get svc kubernetes -o json | jq -er --arg pattern "$v4" '
  select(.spec.type=="ClusterIP" and .spec.clusterIPs==[.spec.clusterIP]) | .spec.clusterIP | select(test($pattern))')
endpoint=$(kube -n default get endpointslices -l kubernetes.io/service-name=kubernetes -o json | jq -er --arg pattern "$v4" '
  [.items[]|select(.addressType=="IPv4" and any(.ports[]; .protocol=="TCP" and .port==6443)) |
   .endpoints[] | select(.conditions.ready==true) | .addresses[]] | unique | select(length==1) | .[0] | select(test($pattern))')
namespace=$(jq -nc --arg ns "$ns" --arg run "$run" '
  {apiVersion:"v1",kind:"Namespace",metadata:{name:$ns,labels:{"fugue.pro/cold-copy-synthetic":$run,"pod-security.kubernetes.io/enforce":"baseline"}}}')
# Create, never adopt a previous namespace or claim.
created=$(kube create -f - -o json <<<"$namespace")
ns_uid=$(jq -er --arg ns "$ns" --arg run "$run" '
  select(.metadata.name==$ns and .metadata.labels["fugue.pro/cold-copy-synthetic"]==$run and
    .metadata.labels["pod-security.kubernetes.io/enforce"]=="baseline") |
  .metadata.uid | select(test("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$"))' <<<"$created")
pv=
bound_pv() {
  kube -n "$ns" get pvc/cold-copy-seed --ignore-not-found -o json | jq -r --arg class "$class" '
    select(.spec.storageClassName==$class and .status.phase=="Bound") | .spec.volumeName | select(test("^pvc-[a-f0-9-]{36}$"))'
}
cleanup() {
  local rc=$? body cleanup_pv
  trap - EXIT
  if (( rc != 0 )); then kube -n "$ns" get pod,pvc -o wide >&2 || true; fi
  if [[ -z "$pv" ]]; then
    if cleanup_pv=$(bound_pv); then
      pv=$cleanup_pv
    else
      echo "Could not establish the synthetic claim's volume identity before cleanup." >&2
      rc=1
    fi
  fi
  body=$(jq -nc --arg uid "$ns_uid" '{apiVersion:"v1",kind:"DeleteOptions",preconditions:{uid:$uid}}')
  if ! kube delete --raw "/api/v1/namespaces/$ns" -f - <<<"$body" >/dev/null; then
    echo "Could not submit UID-bound cleanup for the synthetic namespace." >&2
    exit 1
  fi
  if ! kubectl --request-timeout=80s wait --for=delete "namespace/$ns" --timeout=70s; then
    echo "Synthetic namespace cleanup did not converge." >&2
    exit 1
  fi
  if [[ -n "$pv" ]] && ! kubectl --request-timeout=65s wait --for=delete "pv/$pv" --timeout=55s; then
    echo "The synthetic volume reclaim did not converge." >&2
    exit 1
  fi
  if [[ -n "$pv" ]]; then
    echo "Synthetic namespace and bound volume cleanup verified."
  fi
  exit "$rc"
}
trap cleanup EXIT
objects=$(jq -nc --arg ns "$ns" --arg source "$source" --arg image "$image" --arg api "$api" --arg endpoint "$endpoint" \
  --rawfile prepare scripts/postgres_cold_synthetic_source.sh -f scripts/postgres_cold_synthetic_objects.jq)
while IFS= read -r object; do
  kube create --dry-run=server -f - -o name <<<"$object" >/dev/null
  kube create -f - -o name <<<"$object"
done < <(jq -c '.[]' <<<"$objects")

actor=(--as="system:serviceaccount:$ns:synthetic-runner" --as-group=system:serviceaccounts
       --as-group="system:serviceaccounts:$ns" --as-group=system:authenticated)
deny() {
  local reply
  reply=$(kube "${actor[@]}" auth can-i "$@" 2>/dev/null) && return 1
  [[ "$reply" == no ]]
}
kube "${actor[@]}" auth can-i -n "$ns" create pods/cold-copy-source --subresource=exec --quiet
deny -n "$ns" create pods/cold-copy-runner --subresource=exec
deny -n "$ns" list secrets
deny -n fugue-system get pods
deny list pods --all-namespaces
deny get nodes
kubectl --request-timeout=135s -n "$ns" wait pod/cold-copy-source pod/cold-copy-runner --for=condition=Ready --timeout=120s
pod_uid() {
  kube -n "$ns" get "pod/cold-copy-$1" -o json | jq -er --arg role "$1" --arg node "$source" --arg image "$image" '
    select(.metadata.deletionTimestamp==null and .metadata.labels["fugue.pro/cold-copy-synthetic"]==$role and
      .spec.nodeName==$node and .spec.hostNetwork!=true and .status.phase=="Running" and
      (.spec.containers|length==1 and .[0].image==$image) and
      (.status.containerStatuses|length==1 and .[0].ready and .[0].restartCount==0) and
      all(.spec.volumes[]?; has("hostPath")==false and has("persistentVolumeClaim")==false)) | .metadata.uid'
}
src_uid=$(pod_uid source)
runner_uid=$(pod_uid runner)
kubectl --request-timeout=305s -n "$ns" exec -i cold-copy-runner -c runner -- sh -ec '
  umask 077; cp /dev/stdin /tmp/fugue-cold.test; chmod 0700 /tmp/fugue-cold.test
  export FUGUE_COLD_PRODUCTION_SYNTHETIC=1 FUGUE_COLD_FIXTURE_NAMESPACE="$1"
  export FUGUE_COLD_FIXTURE_SOURCE="$2" FUGUE_COLD_FIXTURE_WORKER="$3"
  export FUGUE_COLD_FIXTURE_SOURCE_UID="$4" FUGUE_COLD_FIXTURE_IMAGE="$5"
  exec /tmp/fugue-cold.test -test.v -test.run "^TestColdDirectProductionSyntheticOnly$" -test.timeout=4m30s
' fixture "$ns" "$source" "$target" "$src_uid" "$image" <"$binary"
[[ $(pod_uid source) == "$src_uid" && $(pod_uid runner) == "$runner_uid" ]]
check_nodes
pv=$(bound_pv)
[[ -n "$pv" ]]
kube get "pv/$pv" -o json | jq -e --arg ns "$ns" --arg class "$class" --arg node "$target" '
  .spec.claimRef.namespace==$ns and .spec.claimRef.name=="cold-copy-seed" and
  .spec.storageClassName==$class and .spec.csi.driver=="local.csi.openebs.io" and
  .spec.persistentVolumeReclaimPolicy=="Delete" and .status.phase=="Bound" and
  (.spec.nodeAffinity.required.nodeSelectorTerms | length==1 and
    any(.[0].matchExpressions[]; (.key=="kubernetes.io/hostname" or .key=="openebs.io/nodename") and
      .operator=="In" and .values==[$node]))' >/dev/null
echo "Production synthetic PostgreSQL cold copy verified on the declared internal nodes and provisioned storage."
