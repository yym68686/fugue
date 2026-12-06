#!/usr/bin/env bash
# Read-only verification of both the data plane and the unchanged receiver.
set -euo pipefail
values=${1:?values JSON}
mode=${2:?--preflight or --verify}
[[ $# == 2 && ( "$mode" == --preflight || "$mode" == --verify ) ]]
jq -e '.enabled == true and (.relay.node != .scraper.node)' "$values" >/dev/null

kube=(kubectl --request-timeout=10s)
ns=fugue-system
receiver=fugue-fugue-observability-prometheus
node="$(jq -er '.relay.node' "$values")"
scraper_node="$(jq -er '.scraper.node' "$values")"
relay_ip="$(jq -er '.relay.address' "$values")"
receiver_ip="$(jq -er '.scraper.receiverAddress' "$values")"
port="$(jq -er '.relay.port' "$values")"
node_uid="$(jq -r '.relay.kubeletNodeUID // ""' "$values")"
kubelet="$(jq -r '.relay.kubeletMetrics // false' "$values")"
[[ "$port" =~ ^[0-9]{4,5}$ && "$relay_ip" =~ ^[0-9.]+$ && "$receiver_ip" =~ ^[0-9.]+$ &&
   "$node" =~ ^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$ && "$scraper_node" =~ ^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$ ]]
"${kube[@]}" get node "$node" "$scraper_node" -o json |
  jq -e --arg relayNode "$node" --arg scraperNode "$scraper_node" --arg uid "$node_uid" '
    (.items|length) == 2 and all(.items[]; any(.status.conditions[]; .type == "Ready" and .status == "True")) and
    any(.items[]; .metadata.name == $relayNode and .metadata.labels["node-role.kubernetes.io/etcd"] == "true" and
      ($uid=="" or .metadata.uid==$uid)) and
    any(.items[]; .metadata.name == $scraperNode)' >/dev/null
"${kube[@]}" -n "$ns" get service "$receiver" -o json |
  jq -e --arg addr "$receiver_ip" '.spec.type=="ClusterIP" and .spec.clusterIP==$addr and any(.spec.ports[]; .port==9090) and
    ((.spec.externalIPs // [])|length)==0' >/dev/null
"${kube[@]}" -n "$ns" get deploy "$receiver" -o json |
  jq -e '.status.readyReplicas>=1 and any(.spec.template.spec.containers[]; .name=="prometheus" and (.args|index("--web.enable-remote-write-receiver")!=null))' >/dev/null

proxy="/api/v1/namespaces/$ns/services/http:$receiver:http/proxy/api/v1/query"
config_proxy="${proxy%/query}/status/config"
query() {
  local encoded
  encoded="$(jq -rn --arg exp "$1" '$exp|@uri')"
  "${kube[@]}" get --raw "$proxy?query=$encoded" |
    jq -e '.status=="success" and (.data.result|length)==1 and (.data.result[0].value[1]|tonumber)>0' >/dev/null
}

etcd_series() {
  local job="$1" encoded transport=""
  [[ "$job" != fugue-etcd-direct-canary ]] || transport=',transport="direct_mtls"'
  encoded="$(jq -rn --arg job "$job" --arg node "$node" --arg transport "$transport" --arg expression \
    '(time()-timestamp(label_replace({__name__=~"etcd_.+",job="JOB",node="NODE"TRANSPORT}, "fugue_verify_metric", "$1", "__name__", "(.+)")))<90' \
    '$expression | sub("JOB"; $job) | sub("NODE"; $node) | sub("TRANSPORT"; $transport) | @uri')"
  "${kube[@]}" get --raw "$proxy?query=$encoded" |
    jq -ce '.status as $status | .data.result | select($status=="success" and length>0) |
      map(.metric | if has("fugue_verify_metric") then del(.job,.transport) else error("missing metric name") end) | sort | unique'
}

etcd_coverage() {
  local legacy direct
  legacy="$(etcd_series fugue-etcd)" && direct="$(etcd_series fugue-etcd-direct-canary)" || return 1
  printf '%s\n' "$legacy" "$direct" | jq -es 'length==2 and (.[0] - .[1] | length)==0' >/dev/null
}
legacy_job_configured() {
  local loaded yaml
  loaded="$("${kube[@]}" get --raw "$config_proxy")" || return 2
  yaml="$(jq -er 'select(.status == "success") | .data.yaml | strings | select(length > 0)' <<<"$loaded")" || return 2
  awk '/^[[:space:]]*- job_name:[[:space:]]*("fugue-etcd"|\047fugue-etcd\047|fugue-etcd)[[:space:]]*$/{found=1} END{exit (found ? 0 : 1)}' <<<"$yaml"
}

legacy_active=false
if legacy_job_configured; then
  legacy_active=true
else
  result=$?
  [[ "$result" == 1 ]] || { echo "Failed to determine the live etcd scrape policy." >&2; exit 1; }
fi
direct_etcd_healthy() {
  query "count((up{job=\"fugue-etcd-direct-canary\",node=\"$node\",transport=\"direct_mtls\"}==1) and ((time()-timestamp(up{job=\"fugue-etcd-direct-canary\",node=\"$node\",transport=\"direct_mtls\"}))<90))==1"
}
direct_kubelet_healthy() {
  if [[ "$kubelet" == false ]]; then return 0; fi
  local path job signal
  for path in nodes cadvisor; do
    job="fugue-kubernetes-$path"
    query "count((up{job=\"$job-direct-canary\",node=\"$node\",transport=\"direct_mtls\"}==1) and ((time()-timestamp(up{job=\"$job-direct-canary\",node=\"$node\",transport=\"direct_mtls\"}))<135))==1" || return 1
    # A cAdvisor proxy is not a readiness dependency after its independent
    # exact-series cutover. Keep the still-required legacy kubelet comparator.
    if [[ "$path" == nodes ]]; then
      query "count(up{job=\"$job\",node=\"$node\"}==1)==1" || return 1
    fi
    case "$path" in nodes) signal=kubelet_running_pods ;; cadvisor) signal=container_memory_working_set_bytes ;; esac
    query "count((time()-timestamp($signal{job=\"$job-direct-canary\",node=\"$node\"}))<135)>0" || return 1
  done
}
if [[ "$mode" == --preflight ]]; then
  if [[ "$legacy_active" == true ]]; then
    query "count(up{job=\"fugue-etcd\",node=\"$node\"}==1)==1"
  else
    direct_etcd_healthy
  fi
  echo "The current etcd scrape path and the private remote-write receiver are available."
  exit 0
fi

kubectl --request-timeout=150s -n "$ns" rollout status deployment/fugue-direct-observation-scraper --timeout=140s
both_jobs='fugue-etcd-direct-canary|fugue-control-node-pressure-direct-canary'
for attempt in {1..24}; do
  if query "count(up{job=~\"$both_jobs\",node=\"$node\",transport=\"direct_mtls\"}==1)==2" && direct_etcd_healthy &&
     query "count((time()-timestamp(etcd_disk_wal_fsync_duration_seconds_count{job=\"fugue-etcd-direct-canary\",node=\"$node\"}))<90)==1" &&
     query "count((time()-timestamp(etcd_disk_backend_commit_duration_seconds_count{job=\"fugue-etcd-direct-canary\",node=\"$node\"}))<90)==1" &&
     query "count(etcd_server_has_leader{job=\"fugue-etcd-direct-canary\",node=\"$node\"}==1)==1" &&
     query "count((time()-timestamp(fugue_host_pressure_stall_seconds_total{job=\"fugue-control-node-pressure-direct-canary\",node=\"$node\",scope=\"some\"}))<90)==3" &&
     { [[ "$legacy_active" == false ]] || { query "count(up{job=\"fugue-etcd\",node=\"$node\"}==1)==1" && etcd_coverage; }; } &&
     direct_kubelet_healthy; then
    echo "Both direct jobs deliver fresh mTLS samples; coverage verified against the legacy comparator when active."
    exit 0
  fi
  if [[ "$attempt" != 24 ]]; then sleep 5; fi
done
echo "Direct observation has not proved fresh delivery." >&2
exit 1
