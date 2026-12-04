#!/usr/bin/env bash
# Use only a disposable local k3s Docker container running the v1beta1
# MutatingAdmissionPolicy API. The binary must target that container's architecture.
set -euo pipefail
node=${1:?disposable local k3s container name}
test_binary=${2:?Linux edge test binary}
[[ "$node" == fugue-vip-admission-rehearsal ]]
[[ "$(docker inspect --format '{{.Config.Image}}' "$node")" == rancher/k3s:* ]]
kube() { docker exec -i "$node" kubectl "$@"; }
namespace="vip-handoff-$(date +%s)"
kube create namespace "$namespace"
helm template fugue deploy/helm/fugue --namespace fugue-system \
  --set originServiceLeaseAdmission.enabled=true \
  --api-versions admissionregistration.k8s.io/v1beta1/MutatingAdmissionPolicy \
  --show-only templates/origin-service-admission.yaml | kube apply -f -
kube -n "$namespace" apply -f - <<'YAML'
apiVersion: apps/v1
kind: Deployment
metadata:
  name: sample-origin
spec:
  replicas: 1
  selector:
    matchLabels:
      app: sample-origin
  template:
    metadata:
      labels:
        app: sample-origin
        app.kubernetes.io/managed-by: fugue
        fugue.pro/app-id: app
        fugue.pro/tenant-id: tenant
        fugue.pro/app-workload: sample-origin
    spec:
      containers:
        - name: origin
          image: alpine:3.22
          command: ["/bin/sh", "-ec"]
          args:
            - |
              printf '#!/bin/sh\nread -r request\nwhile read -r line; do [ "${#line}" -le 1 ] && break; done\nprintf "HTTP/1.1 200 OK\\r\\nConnection: close\\r\\n\\r\\n"\nhostname\n' >/tmp/witness
              chmod +x /tmp/witness
              exec nc -lk -p 8080 -e /tmp/witness
          ports:
            - name: http
              containerPort: 8080
          readinessProbe:
            tcpSocket:
              port: http
YAML
kube -n "$namespace" rollout status deploy/sample-origin --timeout=60s
old_pod="$(kube -n "$namespace" get pods -l app=sample-origin -o jsonpath='{.items[0].metadata.name}')"
rs_uid="$(kube -n "$namespace" get rs -l app=sample-origin -o jsonpath='{.items[0].metadata.uid}')"
cohort() { kube -n "$namespace" get pod "$1" -o json | jq -er '.metadata.labels["fugue.pro/origin-replicaset-uid"]'; }
[[ "$(cohort "$old_pod")" == "$rs_uid" ]]
kube -n "$namespace" --as=system:serviceaccount:fugue-system:fugue-fugue-control-plane-sa --as-group=system:masters create -f - <<YAML
apiVersion: v1
kind: Service
metadata:
  name: fugue-origin-sample
  labels:
    fugue.pro/origin-service-revision: "true"
spec:
  selector:
    app: sample-origin
    fugue.pro/origin-replicaset-uid: "$rs_uid"
  ports:
    - name: http
      protocol: TCP
      port: 8080
      targetPort: 8080
YAML
ip="$(kube -n "$namespace" get svc fugue-origin-sample -o jsonpath='{.spec.clusterIP}')"
wait_vip() {
  for ((i=0;i<30;i++)); do
    if [[ "$(docker exec "$node" wget -T 1 -qO- "http://$ip:8080/" || true)" == "$1" ]]; then
      return
    fi
    sleep 1
  done
  echo "VIP did not reach the expected pod: $1" >&2
  return 1
}
wait_vip "$old_pod"
kube -n "$namespace" delete pod "$old_pod" --wait=false
new_pod=""
for ((i=0;i<30;i++)); do
  new_pod="$(kube -n "$namespace" get pods -l app=sample-origin -o json | jq -r '.items[] | select(.metadata.deletionTimestamp == null) | .metadata.name')"
  [[ -n "$new_pod" && "$new_pod" != "$old_pod" ]] && break
  sleep 1
done
[[ -n "$new_pod" && "$new_pod" != "$old_pod" ]]
# Assert the tag without waiting for readiness or running any attestation patch.
[[ "$(cohort "$new_pod")" == "$rs_uid" ]]
kube -n "$namespace" wait "pod/$new_pod" --for=condition=Ready --timeout=60s
wait_vip "$new_pod"
echo "replacement reached through the unchanged VIP: $old_pod -> $new_pod"

# DNS injection is limited to the isolated container's OUTPUT chain.
installed=""
vip_fault=""
cleanup() {
  if [[ -n "$vip_fault" ]]; then
    docker exec "$node" iptables -t raw -D OUTPUT -p tcp -d "$ip" --dport 8080 -m comment --comment "$namespace" -j DROP
  fi
  for protocol in $installed; do
    docker exec "$node" iptables -D OUTPUT -p "$protocol" --dport 53 -m comment --comment "$namespace" -j REJECT
  done
}
trap cleanup EXIT
for protocol in tcp udp; do
  docker exec "$node" iptables -I OUTPUT 1 -p "$protocol" --dport 53 -m comment --comment "$namespace" -j REJECT
  installed="$installed $protocol"
done
test_path="/tmp/$namespace.test"
docker cp "$test_binary" "$node:$test_path"
run_dispatch() {
  docker exec -e "FUGUE_TEST_ISOLATED_ORIGIN_SERVICE=$ip:8080" -e "FUGUE_TEST_ISOLATED_ORIGIN_POD=$new_pod" \
    -e "FUGUE_TEST_ISOLATED_ORIGIN_UNREACHABLE=$1" \
    "$node" "$test_path" -test.run '^TestOriginVIPIsolatedCluster$' -test.v -test.timeout=20s
}
# EndpointSlice and route remain ready, while the client cannot connect. No
# successful dispatch may be attested until actual forwarding is restored.
docker exec "$node" iptables -t raw -I OUTPUT 1 -p tcp -d "$ip" --dport 8080 -m comment --comment "$namespace" -j DROP
vip_fault=1
run_dispatch 1
docker exec "$node" iptables -t raw -D OUTPUT -p tcp -d "$ip" --dport 8080 -m comment --comment "$namespace" -j DROP
vip_fault=""
run_dispatch 0
