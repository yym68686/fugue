#!/usr/bin/env bash
# Starts its own unpublished two-node K3s fixture; never uses a kubeconfig
# from the caller. It does not mount production CRI logs or run a collector.
set -euo pipefail

[[ "$#" -le 1 ]]
cohort_binary=${1:-}
if [[ -n "$cohort_binary" ]]; then
  [[ -f "$cohort_binary" && -x "$cohort_binary" && ! -L "$cohort_binary" ]]
fi
k3s=rancher/k3s:v1.35.10-k3s1@sha256:8262ca99a558dca0c0437443421986480b2359f9118f2371359f88a41514522f
base="fugue-log-cursor-$(openssl rand -hex 5)"
server="$base-server"
receiver="$base-receiver"
namespace=fugue-retained-log-fixture
class=fugue-fixture-logs-retain
network= server_id= receiver_id= declaration= authority= canary= baseline=

cleanup() {
  local rc=$?
  for id in "$receiver_id" "$server_id"; do
    [[ -n "$id" ]] || continue
    if (( rc != 0 )); then docker logs --tail 12 "$id" >&2 || true; fi
    docker rm -fv "$id" >/dev/null || true
  done
  if [[ -n "$network" ]]; then docker network rm "$network" >/dev/null || true; fi
  if [[ -n "$declaration" ]]; then rm -- "$declaration"; fi
  if [[ -n "$authority" ]]; then rm -- "$authority"; fi
  if [[ -n "$canary" ]]; then rm -- "$canary"; fi
  if [[ -n "$baseline" ]]; then rm -- "$baseline"; fi
  exit "$rc"
}
trap cleanup EXIT
network=$(docker network create "$base")
export K3S_TOKEN
K3S_TOKEN=$(openssl rand -hex 32)
if [[ "${GITHUB_ACTIONS:-}" == true ]]; then echo "::add-mask::$K3S_TOKEN"; fi
server_id=$(docker run -d --privileged --network "$network" --name "$server" --hostname "$server" \
  --label fugue.test.log-retain=disposable --tmpfs /run --tmpfs /var/run -e K3S_TOKEN "$k3s" server \
  --disable=traefik,servicelb,metrics-server --write-kubeconfig-mode=0600)
[[ "$(docker inspect -f '{{len .HostConfig.PortBindings}}' "$server_id")" == 0 ]]
kube() { docker exec "$server_id" kubectl --kubeconfig=/etc/rancher/k3s/k3s.yaml --request-timeout=180s "$@"; }
kube_stdin() { docker exec -i "$server_id" kubectl --kubeconfig=/etc/rancher/k3s/k3s.yaml --request-timeout=180s "$@"; }
if [[ -n "$cohort_binary" ]]; then
  # Exercise the real Lease API before joining the worker. The test also
  # verifies the single-node fixture inventory and namespace identity.
  for ((i=0; i<45; i++)); do
    if kube --request-timeout=3s get "node/$server" -o name >/dev/null 2>&1; then
      break
    fi
    sleep 2
  done
  kube --request-timeout=95s wait "node/$server" --for=condition=Ready --timeout=90s
  kube create namespace fugue-log-cursor-fixture
  kube label namespace fugue-log-cursor-fixture fugue.test/log-cursor=disposable
  docker cp "$cohort_binary" "$server_id:/tmp/log-cohort.test"
  docker exec -e FUGUE_LOG_DISPOSABLE_K3S=1 "$server_id" /tmp/log-cohort.test \
    -test.run '^TestRemoteCohortOnDisposableK3s$' -test.v -test.timeout 90s
fi
receiver_id=$(docker run -d --privileged --network "$network" --name "$receiver" --hostname "$receiver" \
  --label fugue.test.log-retain=disposable --tmpfs /run --tmpfs /var/run -e K3S_TOKEN \
  -e "K3S_URL=https://$server:6443" "$k3s" agent)
unset K3S_TOKEN
for id in "$server_id" "$receiver_id"; do
  [[ "$(docker inspect -f '{{len .HostConfig.PortBindings}}' "$id")" == 0 ]]
done

for ((i=0; i<60; i++)); do
  if kube --request-timeout=3s get nodes -o json 2>/dev/null |
    jq -e --arg s "$server" --arg r "$receiver" '([.items[].metadata.name]|sort) == ([$s,$r]|sort)' >/dev/null; then
    break
  fi
  sleep 2
done
kube wait "node/$server" "node/$receiver" --for=condition=Ready --timeout=90s
kube -n kube-system rollout status deployment/local-path-provisioner --timeout=120s
# Reuse the image that the provisioner itself pulls on the receiver, so
# the probe does not depend on pulling another K3s node image inside K3s.
helper_image=$(kube -n kube-system get configmap local-path-config -o json |
  jq -er '.data["helperPod.yaml"]|split("\n")[]|capture("^\\s*image:\\s*\"?(?<image>[^\\s\"]+)\"?\\s*$").image')
[[ "$helper_image" == *busybox* && "$helper_image" =~ ^[a-zA-Z0-9._/:@-]+$ ]]
kube create namespace "$namespace"
kube_stdin apply -f - <<EOF
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: $class
  annotations: {defaultVolumeType: local}
provisioner: rancher.io/local-path
reclaimPolicy: Retain
volumeBindingMode: WaitForFirstConsumer
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  namespace: $namespace
  name: receiver
spec:
  storageClassName: $class
  accessModes: [ReadWriteOnce]
  volumeMode: Filesystem
  resources:
    requests: {storage: 1Gi}
EOF
kube -n "$namespace" get pvc receiver -o json |
  jq -e '.status.phase == "Pending" and (.spec.volumeName // "") == ""' >/dev/null

probe() {
  local name=$1 mode=$2 command=$3
  kube_stdin -n "$namespace" apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $name
spec:
  automountServiceAccountToken: false
  restartPolicy: Never
  nodeSelector:
    kubernetes.io/hostname: $receiver
  containers:
  - name: probe
    image: $helper_image
    command: ["/bin/sh", "-ec", $(jq -n --arg command "$command" '$command')]
    securityContext:
      allowPrivilegeEscalation: false
      readOnlyRootFilesystem: true
      capabilities: {drop: ["ALL"]}
    volumeMounts:
    - {name: checkpoint, mountPath: /checkpoint, readOnly: $mode}
  volumes:
  - name: checkpoint
    persistentVolumeClaim: {claimName: receiver, readOnly: $mode}
EOF
  kube -n "$namespace" wait "pod/$name" --for=jsonpath='{.status.phase}'=Succeeded --timeout=160s
  kube -n "$namespace" get "pod/$name" -o json |
    jq -e --arg node "$receiver" '.spec.nodeName == $node' >/dev/null
}

probe first false 'umask 077; mkdir /checkpoint/journal; printf retained-test-record > /checkpoint/journal/staging; sync; mv /checkpoint/journal/staging /checkpoint/journal/committed; sync'
pv=$(kube -n "$namespace" get pvc receiver -o json |
  jq -er 'select(.status.phase == "Bound") | .spec.volumeName | select(test("^pvc-[0-9a-f-]+$"))')
uid=$(kube -n "$namespace" get pvc receiver -o jsonpath='{.metadata.uid}')
kube get pv "$pv" -o json |
  jq -e --arg node "$receiver" --arg class "$class" --arg uid "$uid" '
    .status.phase == "Bound" and .spec.claimRef.uid == $uid and
    .spec.storageClassName == $class and .spec.persistentVolumeReclaimPolicy == "Retain" and
    (.spec.local.path | type == "string") and (.spec.hostPath == null) and
    (.spec.nodeAffinity.required.nodeSelectorTerms | length) == 1 and
    any(.spec.nodeAffinity.required.nodeSelectorTerms[0].matchExpressions[];
      .key == "kubernetes.io/hostname" and .operator == "In" and .values == [$node])' >/dev/null
kube -n "$namespace" delete pod first --wait=true --timeout=60s
probe replacement true 'test -d /checkpoint/journal; test "$(stat -c %a /checkpoint/journal)" = 700; test "$(head -n 1 /checkpoint/journal/committed)" = retained-test-record'
kube -n "$namespace" delete pod replacement --wait=true --timeout=60s
kube -n "$namespace" delete pvc receiver --wait=true --timeout=60s
kube wait "pv/$pv" --for=jsonpath='{.status.phase}'=Released --timeout=60s
kube get pv "$pv" -o json |
  jq -e --arg uid "$uid" '.spec.persistentVolumeReclaimPolicy == "Retain" and .spec.claimRef.uid == $uid' >/dev/null

echo "Retained log volume bound only to the second node, survived Pod replacement, and was retained after claim deletion."

# Rehearse the actual declarative lane against this cluster twice. The
# child command cannot reach an ambient kubectl context.
kube create namespace fugue-system
declaration=$(mktemp "${TMPDIR:-/tmp}/fugue-log-receiver-declaration.XXXXXXXX")
node_uid=$(kube get node "$receiver" -o jsonpath='{.metadata.uid}')
jq -n --arg node "$receiver" --arg uid "$node_uid" '
  {schema:"fugue-log-receiver-storage/v1",name:"fugue-telemetry-log-receiver-test",
   node:$node,nodeUID:$uid,storageClass:"fugue-log-checkpoints-fixture-retain",
   probeImage:"docker.io/rancher/mirrored-library-busybox@sha256:101b4afd76732482eff9b95cae5f94bcf295e521fbec4e01b69c5421f3f3f3e5"}' > "$declaration"
kubectl() {
  if [[ "${FUGUE_FIXTURE_LOKI:-}" == yes && "$#" == 4 && "$2" == get && "$3" == --raw &&
        "$4" == '/api/v1/namespaces/fugue-system/services/http:fugue-fugue-observability-loki:http/proxy/loki/api/v1/query_range?'* ]]; then
    # The real fixture Job emits these bytes. Only replace the Loki endpoint;
    # production observes the real exporter and Loki, never kubectl logs.
    local pod
    pod=$(docker exec "$server_id" kubectl -n fg-fugue-log-receiver-canary-99 get pods \
      -l fugue.pro/log-baseline=log-baseline-1 -o jsonpath='{.items[0].metadata.name}')
    docker exec "$server_id" kubectl -n fg-fugue-log-receiver-canary-99 logs "$pod" -c marker |
      jq -Rn --arg source "kubernetes://fg-fugue-log-receiver-canary-99/$pod/marker" '
        {status:"success", data:{result:[{values:[inputs | ["0", ({source:$source,message:.}|tojson)]]}]}}'
  elif [[ " $* " == *" -f - "* ]]; then
    docker exec -i "$server_id" kubectl --kubeconfig=/etc/rancher/k3s/k3s.yaml "$@"
  else
    docker exec "$server_id" kubectl --kubeconfig=/etc/rancher/k3s/k3s.yaml "$@"
  fi
}
export server_id
export -f kubectl
bash scripts/stage_log_receiver_storage.sh "$declaration"
bash scripts/stage_log_receiver_storage.sh "$declaration"
kube -n fugue-system get deployment,lease -o json | jq -e '.items == []' >/dev/null
echo "The production staging script is idempotent and does not acquire log ownership."

authority=$(mktemp "${TMPDIR:-/tmp}/fugue-log-receiver-authority.XXXXXXXX")
jq --arg node "$receiver" '.name = "fugue-telemetry-log-receiver-test" | .node = $node' \
  deploy/environments/production/observability/log-receiver-authority.json > "$authority"
# An unexpectedly broad pre-existing role must never be bound.
kube -n fugue-system create role fugue-telemetry-log-receiver-test --verb=get --resource=secrets
if bash scripts/stage_log_receiver_authority.sh "$declaration" "$authority"; then
  echo "The staging script accepted a broader existing Role." >&2
  exit 1
fi
kube -n fugue-system get serviceaccount,rolebinding,lease -o json |
  jq -e 'all(.items[]; .metadata.name != "fugue-telemetry-log-receiver-test")' >/dev/null
kube -n fugue-system delete role fugue-telemetry-log-receiver-test
bash scripts/stage_log_receiver_authority.sh "$declaration" "$authority"
bash scripts/stage_log_receiver_authority.sh "$declaration" "$authority"
canary=$(mktemp "${TMPDIR:-/tmp}/fugue-log-receiver-canary.XXXXXXXX")
jq '.receiver = "fugue-telemetry-log-receiver-test" | .namespace = "fg-fugue-log-receiver-canary-99"' \
  deploy/environments/production/observability/log-receiver-canary.json > "$canary"
bash scripts/stage_log_receiver_canary.sh "$canary" "$declaration"
bash scripts/stage_log_receiver_canary.sh "$canary" "$declaration"
kube_stdin create -f - <<'EOF'
apiVersion: coordination.k8s.io/v1
kind: Lease
metadata:
  name: fugue-fugue-telemetry-agent-log-cursors
  namespace: fugue-system
  annotations: {fugue.pro/log-checkpoint-pointer: fixture}
spec: {holderIdentity: fixture-incumbent}
---
apiVersion: v1
kind: Service
metadata:
  name: fugue-fugue-observability-loki
  namespace: fugue-system
spec:
  ports: [{name: http, port: 3100}]
EOF
baseline=$(mktemp "${TMPDIR:-/tmp}/fugue-log-receiver-baseline.XXXXXXXX")
jq '.receiver = "fugue-telemetry-log-receiver-test" | .namespace = "fg-fugue-log-receiver-canary-99" |
    .run = 1 | .probeCRI = true' \
  deploy/environments/production/observability/log-receiver-baseline.json > "$baseline"
FUGUE_FIXTURE_LOKI=yes bash scripts/verify_log_receiver_baseline.sh "$baseline" "$canary" "$declaration"
FUGUE_FIXTURE_LOKI=yes bash scripts/verify_log_receiver_baseline.sh "$baseline" "$canary" "$declaration"
kube -n fugue-system patch lease fugue-telemetry-log-receiver-test --type=merge -p '{"spec":{"holderIdentity":"test-owner"}}'
if bash scripts/stage_log_receiver_authority.sh "$declaration" "$authority"; then
  echo "The staging script accepted a live receiver Lease." >&2
  exit 1
fi
if bash scripts/stage_log_receiver_canary.sh "$canary" "$declaration"; then
  echo "The canary scope script accepted a live receiver Lease." >&2
  exit 1
fi
if FUGUE_FIXTURE_LOKI=yes bash scripts/verify_log_receiver_baseline.sh "$baseline" "$canary" "$declaration"; then
  echo "The baseline script accepted a live receiver Lease." >&2
  exit 1
fi
kube -n fugue-system get lease fugue-telemetry-log-receiver-test -o json |
  jq -e '.spec.holderIdentity == "test-owner"' >/dev/null
echo "The production authority lane is idempotent while empty and does not overwrite a live Lease."
