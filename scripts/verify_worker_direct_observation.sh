#!/usr/bin/env bash
# Read-only check for one separately named kubelet-only release. Promotion
# of the legacy proxy targets is deliberately outside this operation.
set -euo pipefail
values=${1:?worker direct observation values required}
release=${2:?worker release identity required}
mode=${3:?--preflight or --verify}
not_before=${4:-}
[[ "$release" =~ ^fugue-worker-metrics-[a-z0-9]{1,10}$ &&
   ( ( $# == 3 && "$mode" == --preflight ) ||
     ( $# == 4 && "$mode" == --verify && "$not_before" =~ ^[0-9]{10}$ ) ) ]]
if [[ "$mode" == --verify ]]; then
  # Allow small clock differences, but never accept an older run's samples.
  now=$(date +%s)
  [[ "$not_before" -ge $((now-300)) && "$not_before" -le "$now" ]]
fi
system=fugue-system
receiver=fugue-fugue-observability-prometheus
deployment="$release-direct-observation"
kube() { kubectl --request-timeout=8s "$@"; }
node=$(jq -er '.relay.node | strings | select(length <= 63 and test("^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$"))' "$values")
scraper=$(jq -er '.scraper.node | strings | select(length <= 63 and test("^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$"))' "$values")
node_uid=$(jq -er '.relay.kubeletNodeUID | strings | select(test("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$"))' "$values")
scraper_uid=$(jq -er '.scraper.nodeUID | strings | select(test("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$"))' "$values")
image=$(jq -er '.relay.image | strings | select(test("^ghcr\\.io/yym68686/fugue-etcd-metrics-relay@sha256:[a-f0-9]{64}$"))' "$values")
scraper_image=$(jq -er '.scraper.image | strings | select(test("^docker\\.io/prom/prometheus@sha256:[a-f0-9]{64}$"))' "$values")
addr=$(jq -er '.relay.address' "$values")
dest=$(jq -er '.scraper.receiverAddress' "$values")
[[ "$node" != "$scraper" && "$node_uid" != "$scraper_uid" ]]
jq -e '.enabled == true and .relay.kubeletOnly == true and .relay.kubeletMetrics == true' "$values" >/dev/null
nodes=$(kube get node "$node" "$scraper" -o json)
jq -e --arg n "$node" --arg a "$node_uid" --arg s "$scraper" --arg b "$scraper_uid" '
  (.items | length)==2 and all(.items[]; .metadata.deletionTimestamp==null and .spec.unschedulable!=true and
   .metadata.name==.metadata.labels["kubernetes.io/hostname"] and
   any(.status.conditions[]; .type=="Ready" and .status=="True") and
   any(.status.conditions[]; .type=="DiskPressure" and .status=="False")) and
  any(.items[]; .metadata.name==$n and .metadata.uid==$a and
    (.metadata.labels|has("node-role.kubernetes.io/control-plane") or has("node-role.kubernetes.io/etcd")|not) and
    .metadata.labels["fugue.io/shared-pool"]=="internal" and .metadata.labels["fugue.io/node-mode"]=="managed-owned") and
  any(.items[]; .metadata.name==$s and .metadata.uid==$b and
    .metadata.labels["fugue.io/shared-pool"]=="internal" and .metadata.labels["fugue.io/node-mode"]=="managed-owned")' <<<"$nodes" >/dev/null
# Candidate labels in the remote-write receiver are stable per node, so two
# independent relays must not publish the same series for a single node.
kube -n "$system" get deployments -l 'app.kubernetes.io/name=fugue-direct-observation,app.kubernetes.io/component=relay' -o json |
  jq -e --arg node "$node" --arg name "$deployment-relay" '
    all(.items[]; .metadata.name==$name or .spec.template.spec.nodeSelector["kubernetes.io/hostname"]!=$node or
      (.spec.replicas==0 and .metadata.generation==.status.observedGeneration and (.status.replicas//0)==0))' >/dev/null
cidr=$(jq -er --arg node "$node" '.items[] | select(.metadata.name==$node) | .spec.podCIDR' <<<"$nodes")
python3 - "$cidr" "$addr" <<'PY'
import ipaddress
import sys

network = ipaddress.IPv4Network(sys.argv[1])
address = ipaddress.IPv4Address(sys.argv[2])
if not network.subnet_of(ipaddress.IPv4Network("10.0.0.0/8")) or network.num_addresses < 4 or address != network.network_address + 1:
    raise SystemExit("relay must bind the selected node's private CNI bridge address")
PY
kube -n "$system" get service "$receiver" -o json | jq -e --arg dest "$dest" '
  .spec.type=="ClusterIP" and .spec.clusterIP==$dest and ((.spec.externalIPs//[])|length)==0 and
  any(.spec.ports[]; .name=="http" and .port==9090)' >/dev/null
kube -n "$system" get deployment "$receiver" -o json | jq -e '
  .status.readyReplicas >= 1 and any(.spec.template.spec.containers[]; .name=="prometheus" and
    (.args | index("--web.enable-remote-write-receiver") != null))' >/dev/null
proxy="/api/v1/namespaces/$system/services/http:$receiver:http/proxy/api/v1/query"
query_true() {
  local expr
  expr=$(jq -nr --arg query "$1" '$query|@uri')
  kube get --raw "$proxy?query=$expr" | jq -e '.status=="success" and (.data.result|length)==1 and (.data.result[0].value[1]|tonumber)>0' >/dev/null
}
config_and_targets="${proxy%/query}/targets"
if ! kube get --raw "$config_and_targets" | jq -e --arg node "$node" '
  .status=="success" and ([.data.activeTargets[] | select(.labels.node==$node and .health=="up" and
    (.labels.job=="fugue-kubernetes-nodes" or .labels.job=="fugue-kubernetes-cadvisor")) | .labels.job] | sort) ==
    ["fugue-kubernetes-cadvisor","fugue-kubernetes-nodes"]' >/dev/null; then
  echo "Both healthy legacy comparators are required for the selected worker." >&2
  exit 1
fi
if [[ "$mode" == --preflight ]]; then
  echo "Worker and scraper incarnations, private receiver and both legacy comparators verified."
  exit 0
fi
for role in relay scraper; do
  case "$role" in relay) host=$node; pinned=$image ;; scraper) host=$scraper; pinned=$scraper_image ;; esac
  kubectl --request-timeout=65s -n "$system" rollout status "deployment/$deployment-$role" --timeout=60s
  kube -n "$system" get deployment "$deployment-$role" -o json | jq -e --arg host "$host" --arg image "$pinned" --arg role "$role" '
    .metadata.generation==.status.observedGeneration and .status.readyReplicas==1 and .status.updatedReplicas==1 and
    .spec.template.spec.nodeSelector["kubernetes.io/hostname"]==$host and
    .spec.template.spec.automountServiceAccountToken==false and
    any(.spec.template.spec.containers[]; .name==$role and .image==$image and
      ($role=="scraper" or (.args|index("--kubelet-only")!=null)))' >/dev/null
done
deadline=$((SECONDS+130))
while (( SECONDS < deadline )); do
  if query_true "count((up{job=~\"fugue-kubernetes-(nodes|cadvisor)-direct-canary\",node=\"$node\",transport=\"direct_mtls\"}==1) and
    (timestamp(up{job=~\"fugue-kubernetes-(nodes|cadvisor)-direct-canary\",node=\"$node\",transport=\"direct_mtls\"})>=$not_before))==2" &&
     query_true "count(timestamp(kubelet_running_pods{job=\"fugue-kubernetes-nodes-direct-canary\",node=\"$node\",transport=\"direct_mtls\"})>=$not_before)==1" &&
     query_true "count(timestamp(container_memory_working_set_bytes{job=\"fugue-kubernetes-cadvisor-direct-canary\",node=\"$node\",transport=\"direct_mtls\"})>=$not_before)>0"; then
    echo "Worker $node has fresh kubelet and cAdvisor samples from private mTLS; legacy targets remain configured."
    exit 0
  fi
  if (( SECONDS < deadline )); then sleep 5; fi
done
echo "The isolated worker release did not prove fresh samples." >&2

# One bounded failure snapshot, before stage_worker pauses the candidate.
# The scraper's Targets API is loopback-only. Expose only classified
# errors and timings, never raw scrape URLs, labels, or lastError text.
if ! kube -n "$system" exec "deployment/$deployment-scraper" -c scraper -- \
    /bin/busybox wget -qO - -T 3 'http://127.0.0.1:9090/api/v1/targets?state=active' |
  jq -ce -f scripts/worker_direct_observation_targets.jq; then
  echo "Worker scraper target snapshot unavailable." >&2
fi
# Use sample timestamps, not the instant query's evaluation timestamp, to
# tell a new remote-write delivery from a retained sample of a previous run.
if ! encoded=$(jq -nr --arg node "$node" '
    "timestamp({__name__=\"up\",job=~\"fugue-kubernetes-(nodes|cadvisor)-direct-canary\",transport=\"direct_mtls\",node="+($node|@json)+"})" | @uri'); then
  echo "Worker receiver snapshot query unavailable." >&2
elif ! kube get --raw "$proxy?query=$encoded" | jq -ce --argjson since "$not_before" '
  select(.status=="success") |
  [.data.result[] | {job:.metric.job, sampledAt:(.value[1]|tonumber)}] |
  {notBefore:$since, receiverSamples:.}'; then
  echo "Worker receiver snapshot unavailable." >&2
fi
exit 1
