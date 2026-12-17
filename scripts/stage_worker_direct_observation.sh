#!/usr/bin/env bash
# Enroll one independent comparison lane; no existing scraper target is removed.
set -euo pipefail
config=${1:?worker observation release declaration required}
[[ $# == 1 ]]
stem=$(jq -er '.release | strings | select(test("^fugue-worker-metrics-[a-z0-9]{1,10}$"))' "$config")
[[ "${config##*/}" == "worker-direct-observation-${stem#fugue-worker-metrics-}.json" ]]
revision=$(jq -er '.relayRevision | strings | select(test("^[a-f0-9]{40}$"))' "$config")
state=$(jq -er '.state | strings | select(.=="compare" or .=="paused" or .=="serving")' "$config")
jq -e '.schema == "fugue-worker-observation/v1" and
  ((del(.comparisonAttempt, .edge) | keys) == ["relayRevision", "release", "schema", "state", "values"]) and
  (if has("edge") then
    (.edge | type=="object" and keys==["group", "tenant", "workload"] and
      (.group | type=="string" and length<=63 and test("^edge-group-[a-z0-9]+(-[a-z0-9]+)*$")) and
      (.tenant | type=="string" and test("^tenant_[a-zA-Z0-9_-]{1,56}$")) and
      (.workload=="static" or .workload=="dynamic"))
   else true end) and
  (if has("comparisonAttempt") then .state == "compare" and
    (.comparisonAttempt | type == "number" and . == floor and . >= 1 and . <= 999)
   else true end) and
  (.values | keys == ["enabled", "relay", "scraper"]) and
  (.values.relay | keys == ["address", "image", "kubeletMetrics", "kubeletNodeUID", "kubeletOnly", "node", "port", "secret", "serverName"]) and
  (.values.scraper |
    (del(.cadvisorSampleLimit, .fullWorkerKubeletMetrics) | keys == ["clientName", "image", "node", "nodeUID", "receiverAddress", "secret"]) and
    (if has("fullWorkerKubeletMetrics") then (.fullWorkerKubeletMetrics | type=="boolean") else true end) and
    (if has("cadvisorSampleLimit") then
      (.cadvisorSampleLimit | type == "number" and . == floor and . >= 36000 and . <= 48000)
     else true end))' "$config" >/dev/null
tmp=$(mktemp -d)
ns=fugue-system
cleanup() { unlink "$tmp/values.json" 2>/dev/null || true; unlink "$tmp/candidate.yaml" 2>/dev/null || true; rmdir "$tmp"; }
trap cleanup EXIT
jq '.values' "$config" >"$tmp/values.json"
values="$tmp/values.json"
image=$(jq -er '.relay.image' "$values")
node=$(jq -er '.relay.node' "$values")
scraper_node=$(jq -er '.scraper.node' "$values")
server=$(jq -er '.relay.serverName' "$values")
client=$(jq -er '.scraper.clientName' "$values")
jq -e --arg stem "$stem" '
  .relay.secret == ($stem+"-relay") and .scraper.secret == ($stem+"-scraper") and
  .relay.serverName == ("relay."+$stem+".internal") and .scraper.clientName == ("scraper."+$stem+".internal")' "$values" >/dev/null
kube() { kubectl --request-timeout=12s "$@"; }
manager="$stem-enrollment"
pause_manager="$stem-pause"
identity="$stem-direct-observation-kubelet"
owned() {
  local object
  object=$(kube -n "$ns" get "$1" --ignore-not-found --show-managed-fields -o json) || return 1
  if [[ -n "$object" ]]; then
    if ! jq -e --arg mgr "$manager" --arg pm "$pause_manager" --arg stem "$stem" '
      .metadata.deletionTimestamp==null and .metadata.annotations["fugue.pro/worker-observation-release"]==$stem and
      any(.metadata.managedFields[]; (.manager==$mgr and .operation=="Apply") or (.manager==$pm and .operation=="Update"))' <<<"$object" >/dev/null; then
      printf 'Object %s is not managed by this enrollment.\n' "$1" >&2
      return 1
    fi
    printf '%s\n' "$object"
  fi
}
params=(--as="system:serviceaccount:$ns:$identity" --as-group=system:serviceaccounts
        --as-group="system:serviceaccounts:$ns" --as-group=system:authenticated)
deny() {
  local reply
  reply=$(kube "${params[@]}" auth can-i "$@" 2>/dev/null) && return 1
  [[ "$reply" == no ]]
}

pause() {
  # Withdrawal must work even while the nominated node, comparators or
  # predecessor are unhealthy. Never take over a same-named foreign object.
  local obj object field patch attempt stopped bad=0
  for obj in "clusterrole/$identity" "deployment/$stem-direct-observation-relay" "deployment/$stem-direct-observation-scraper"; do
    if ! object=$(owned "$obj"); then bad=1; continue; fi
    [[ -n "$object" ]] || continue
    if [[ "$obj" == clusterrole/* ]]; then
      field=/rules
      patch='[]'
      if jq -e '.rules == null or .rules == []' <<<"$object" >/dev/null; then continue; fi
    else
      field=/spec/replicas
      patch=0
      if jq -e '.spec.replicas == 0' <<<"$object" >/dev/null; then continue; fi
    fi
    patch=$(jq -ce --arg field "$field" --argjson value "$patch" '
      [{op:"test",path:"/metadata/uid",value:.metadata.uid},
       {op:"test",path:"/metadata/resourceVersion",value:.metadata.resourceVersion},
       {op:"replace",path:$field,value:$value}]' <<<"$object") || { bad=1; continue; }
    kube -n "$ns" patch "$obj" --type=json --field-manager="$pause_manager" -p "$patch" -o name || bad=1
  done
  deny get "nodes/$node" --subresource=metrics || bad=1
  for role in relay scraper; do
    obj="deployment/$stem-direct-observation-$role"
    if ! object=$(owned "$obj"); then bad=1; continue; fi
    if [[ -n "$object" ]]; then
      stopped=false
      for ((attempt=0; attempt<15; attempt++)); do
        if owned "$obj" | jq -e -f scripts/worker_direct_observation_stopped.jq >/dev/null; then
          stopped=true
          break
        fi
        sleep 2
      done
      if ! "$stopped"; then
        printf 'Could not verify that %s drained its last replica.\n' "$obj" >&2
        bad=1
      fi
    fi
  done
  [[ "$bad" == 0 ]]
}

if [[ "$state" == paused ]]; then
  pause
  echo "Worker comparison is paused; scoped kubelet permission withdrawn. Legacy policy was not changed."
  exit 0
fi
if ! deny get "nodes/$node" --subresource=proxy || ! deny list nodes || ! deny -n "$ns" get secrets; then
  echo "A broader grant already applies to this relay service account." >&2
  exit 1
fi

# Do not let a queued declaration install a different image from another run.
published() {
  kube -n "$ns" get deploy fugue-direct-observation-relay -o json | jq -e --arg image "$image" --arg rev "$revision" '
    .metadata.deletionTimestamp==null and .status.readyReplicas==1 and .status.updatedReplicas==1 and
    .status.observedGeneration==.metadata.generation and .spec.template.metadata.annotations["fugue.pro/oci-revision"]==$rev and
    any(.spec.template.spec.containers[]; .name=="relay" and .image==$image)' >/dev/null
}
if [[ "$state" == serving ]]; then
  # The direct pair is the only collector now. Never re-enroll or pause it.
  bash scripts/verify_worker_direct_observation.sh "$config" --preflight
  [[ "${BASE_SHA:?}" =~ ^[a-f0-9]{40}$ ]]
  previous=$(git show "$BASE_SHA:$config")
  if [[ $(jq -er '.values.relay.image' <<<"$previous") != "$image" ]]; then
    published
    python3 -B -m scripts.worker_relay_placement "$config" --upgrade <<<"$previous"
  else
    python3 -B -m scripts.worker_relay_placement "$config"
  fi
  exit 0
fi

published
bash scripts/verify_worker_direct_observation.sh "$config" --preflight
edge_tenant=$(jq -r '.edge.tenant // ""' "$config")
helm template "$stem" deploy/helm/fugue-direct-observation --namespace "$ns" -f "$values" |
  kube annotate --local -f - "fugue.pro/worker-observation-release=$stem" -o json |
  jq -se --arg tenant "$edge_tenant" --arg relay "$stem-direct-observation-relay" \
    -f scripts/worker_direct_observation_placement.jq >"$tmp/candidate.yaml"

resources="$tmp/candidate.yaml"
for obj in "configmap/$stem-direct-observation-scrape" "serviceaccount/$stem-direct-observation-kubelet" \
  "clusterrole/$stem-direct-observation-kubelet" "clusterrolebinding/$stem-direct-observation-kubelet" \
  "deployment/$stem-direct-observation-relay" "deployment/$stem-direct-observation-scraper"; do
  live=$(owned "$obj")
  if [[ -n "$live" ]] && jq -e --arg mgr "$pause_manager" 'any(.metadata.managedFields[]; .manager==$mgr)' <<<"$live" >/dev/null; then
    echo "A paused comparison generation cannot be re-enrolled." >&2
    exit 1
  fi
done
kube apply --server-side --dry-run=server --field-manager="$manager" -f "$resources" -o name
bash scripts/provision_direct_observation_tls.sh "$ns" "$stem" "$server" "$client" --apply
enroll() {
  local not_before
  not_before=$(date +%s) || return 1
  kube apply --server-side --field-manager="$manager" -f "$resources" -o name || return 1
  kube get "clusterrole/$identity" -o json | jq -e --arg node "$node" '
    .rules == [{apiGroups:[""],resources:["nodes/metrics"],resourceNames:[$node],verbs:["get"]}] and
    .aggregationRule==null' >/dev/null || return 1
  kube get "clusterrolebinding/$identity" -o json | jq -e --arg identity "$identity" --arg ns "$ns" '
    .roleRef == {apiGroup:"rbac.authorization.k8s.io",kind:"ClusterRole",name:$identity} and
    .subjects == [{kind:"ServiceAccount",namespace:$ns,name:$identity}]' >/dev/null || return 1
  kube "${params[@]}" auth can-i get "nodes/$node" --subresource=metrics --quiet || return 1
  deny get "nodes/$scraper_node" --subresource=metrics || return 1
  deny get "nodes/$node" --subresource=proxy || return 1
  deny list nodes || return 1
  deny -n "$ns" get secrets || return 1
  bash scripts/verify_worker_direct_observation.sh "$config" --verify "$not_before"
}
if ! enroll; then
  echo "Worker comparison verification failed; pausing only the candidate." >&2
  if ! pause; then echo "Automatic pause was not fully verified; a paused declaration can retry it." >&2; fi
  exit 1
fi
