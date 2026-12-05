#!/usr/bin/env bash
# Use only a disposable local k3s Docker container running the v1beta1
# MutatingAdmissionPolicy API. The binary must target that container's architecture.
set -euo pipefail
node=${1:?disposable local k3s container name}
test_binary=${2:?Linux edge test binary}
[[ "$node" == fugue-vip-admission-rehearsal ]]
[[ "$(docker inspect --format '{{.Config.Image}}' "$node")" == rancher/k3s:* ]]
[[ "$(docker inspect --format '{{index .Config.Labels "fugue.test.origin-vip"}}' "$node")" == disposable ]]
kube() { docker exec -i "$node" kubectl "$@"; }
namespace="vip-handoff-$(date +%s)"
kube create namespace "$namespace"
helm template fugue deploy/helm/fugue --namespace fugue-system \
  --set originServiceLeaseAdmission.enabled=true \
  --api-versions admissionregistration.k8s.io/v1beta1/MutatingAdmissionPolicy \
  --show-only templates/origin-service-admission.yaml | kube apply -f -
# API registration and a ready Node do not imply the asynchronous policy
# type-checker has reconciled the policies that were just created.
foundation_ready=false
for ((i=0;i<30;i++)); do
  if kube --request-timeout=5s get validatingadmissionpolicy \
      fugue-fugue-origin-service fugue-fugue-origin-pod-cohort fugue-fugue-origin-endpoints -o json |
      jq -e '.items | length == 3 and all(.[]; .spec.failurePolicy == "Fail" and .status.observedGeneration == .metadata.generation and (.status | has("typeChecking")))' >/dev/null; then
    foundation_ready=true
    break
  fi
  sleep 1
done
if ! "$foundation_ready"; then
  echo 'Disposable K3s has not type-checked the fail-closed VIP admission policies' >&2
  exit 1
fi
kube apply -f - <deploy/helm/fugue/crds/managedapps.fugue.pro.yaml
kube wait crd/managedapps.fugue.pro --for=condition=Established --timeout=20s
kube -n "$namespace" apply -f - <<'YAML'
apiVersion: fugue.pro/v1alpha1
kind: ManagedApp
metadata:
  name: sample-origin
spec:
  name: sample-origin
  tenantID: tenant
  appID: app
  appSpec:
    continuity:
      zero_downtime:
        enabled: true
        mode: safe
        strategy: stable_candidate
YAML
python3 -B - "$node" "$namespace" <<'PYTHON'
import sys
from unittest.mock import patch
from scripts import reconcile_origin_vip_enrollment as enrollment

node, namespace = sys.argv[1:]
run = enrollment.run

def isolated(argv, *args, **kwargs):
    if argv[0] == 'kubectl':
        argv = ['docker', 'exec', '-i', node, *argv]
    return run(argv, *args, **kwargs)

with patch.object(enrollment, 'run', isolated):
    declaration = {'schema': 'fugue.origin-vip-enrollment/v1', 'previousTargets': [],
                   'clusterUID': enrollment.get('namespace', 'kube-system')['metadata']['uid'],
                   'target': {'tenant': 'tenant', 'app': 'app', 'namespace': namespace, 'managedApp': 'sample-origin',
                              'uid': enrollment.get('managedapps.fugue.pro', 'sample-origin', '-n', namespace)['metadata']['uid']}}
    enrollment.reconcile(declaration)
    enrollment.reconcile(declaration)  # exact replay is read-only
PYTHON
install_fixture_deployment() {
  local fixture_namespace=${1:-$namespace} fixture_tenant=${2:-tenant}
  sed "s/fugue.pro\/tenant-id: tenant$/fugue.pro\/tenant-id: $fixture_tenant/" <<'YAML' | kube -n "$fixture_namespace" apply -f -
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
              tee /tmp/witness >/dev/null <<'WITNESS'
              #!/bin/sh
              IFS=' ' read -r method path protocol || exit 0
              length=0
              cr=$(printf '\r')
              while IFS= read -r line; do
                line=${line%"$cr"}
                [ -n "$line" ] || break
                case "$line" in
                  [Cc]ontent-[Ll]ength:\ *) length=${line#*: } ;;
                esac
              done
              case "$method $path" in
                'POST /stream')
                  printf 'start\n' >>/tmp/stream-attempts
                  if [ "$length" != 16 ] || [ "$(head -c "$length")" != 'one VIP dispatch' ]; then
                    printf 'HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n'
                    exit 1
                  fi
                  printf 'HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: %s\n\n' "$(hostname)"
                  for i in 1 2 3 4 5 6 7 8 9 10 11 12; do
                    if [ -f /tmp/stream-release ]; then
                      printf 'data: complete\n\n'
                      exit 0
                    fi
                    sleep 1
                  done
                  exit 1 ;;
              esac
              printf 'HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n'
              hostname
              WITNESS
              chmod +x /tmp/witness
              exec nc -lk -p 8080 -e /tmp/witness
          ports:
            - name: http
              containerPort: 8080
          readinessProbe:
            tcpSocket:
              port: http
YAML
}
install_fixture_deployment
kube -n "$namespace" rollout status deploy/sample-origin --timeout=60s
old_pod="$(kube -n "$namespace" get pods -l app=sample-origin -o jsonpath='{.items[0].metadata.name}')"
rs_uid="$(kube -n "$namespace" get rs -l app=sample-origin -o jsonpath='{.items[0].metadata.uid}')"
rs_name="$(kube -n "$namespace" get rs -l app=sample-origin -o jsonpath='{.items[0].metadata.name}')"
cohort() { kube -n "$namespace" get pod "$1" -o json | jq -er '.metadata.labels["fugue.pro/origin-replicaset-uid"]'; }
[[ "$(cohort "$old_pod")" == "$rs_uid" ]]

# Probe the actual admission chain without creating or running another Pod.
# A single matching half of the tenant/app pair must not enroll a Pod, and
# a supplied label must not grant an unenrolled application cohort identity.
cohort_dry_run() {
  jq -n --arg ns "$namespace" --arg owner "$rs_name" --arg uid "$rs_uid" \
    --arg tenant "$1" --arg app "$2" --arg cohort "${3:-}" '
    {apiVersion:"v1",kind:"Pod",metadata:{name:"cohort-dry-run",namespace:$ns,
      labels:({"app.kubernetes.io/managed-by":"fugue","fugue.pro/app-workload":"sample-origin",
        "fugue.pro/tenant-id":$tenant,"fugue.pro/app-id":$app} +
        (if $cohort == "" then {} else {"fugue.pro/origin-replicaset-uid":$cohort} end)),
      ownerReferences:[{apiVersion:"apps/v1",kind:"ReplicaSet",name:$owner,uid:$uid,controller:true}]},
      spec:{containers:[{name:"origin",image:"alpine:3.22"}]}}' |
    kube --as=system:serviceaccount:kube-system:replicaset-controller --as-group=system:masters \
      -n "$namespace" create --dry-run=server -f - -o json
}
[[ "$(cohort_dry_run tenant app | jq -er '.metadata.labels["fugue.pro/origin-replicaset-uid"]')" == "$rs_uid" ]]
cohort_dry_run tenant other-app | jq -e '.metadata.labels | has("fugue.pro/origin-replicaset-uid") | not' >/dev/null
cohort_dry_run other-tenant app | jq -e '.metadata.labels | has("fugue.pro/origin-replicaset-uid") | not' >/dev/null
if refused=$(cohort_dry_run other-tenant app "$rs_uid" 2>&1); then
  echo 'Unenrolled Pod could claim cohort identity' >&2
  exit 1
fi
[[ "$refused" == *'only the cohort authority can attest an unchanged enrolled Pod owner'* ]]
echo 'admission scope: exact pair tagged; partial matches unchanged; unenrolled label refused'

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
  local expected_pod=$1 service_ip=${2:-$ip}
  for ((i=0;i<30;i++)); do
    if [[ "$(docker exec "$node" wget -T 1 -qO- "http://$service_ip:8080/" || true)" == "$expected_pod" ]]; then
      return
    fi
    sleep 1
  done
  echo "VIP did not reach the expected pod: $expected_pod" >&2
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
cleanup() {
  if docker exec "$node" iptables -t raw -C OUTPUT -p tcp -d "$ip" --dport 8080 -m comment --comment "$namespace" -j DROP 2>/dev/null; then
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
dns_packets() {
  docker exec "$node" iptables -nvxL OUTPUT | awk -v tag="$namespace" '
    $3 == "REJECT" && index($0, "/* " tag " */") && /dpt:53/ { rules++; packets += $1 }
    END { if (rules != 2) exit 1; print packets + 0 }'
}
dns_before=$(dns_packets)
test_path="/tmp/$namespace.test"
docker cp "$test_binary" "$node:$test_path"
caddy_binary=${FUGUE_TEST_CADDY_BINARY:-}
if [[ -n "$caddy_binary" ]]; then
  docker cp "$caddy_binary" "$node:/tmp/fugue-rehearsal-caddy"
  docker exec "$node" chmod 0755 /tmp/fugue-rehearsal-caddy
  caddy_binary=/tmp/fugue-rehearsal-caddy
fi
observer_binary=${FUGUE_TEST_VIP_OBSERVER_BINARY:-}
if [[ -n "$observer_binary" ]]; then
  [[ -n "$caddy_binary" ]]
  docker cp "$observer_binary" "$node:/tmp/fugue-vip-observer.test"
  observer_binary=/tmp/fugue-vip-observer.test
  # The production observer accepts only publicly routable IPv4/IPv6 and
  # dials port 443. Put a fixture address on loopback inside this disposable
  # network namespace; no probe to that address leaves the container.
  docker exec "$node" ip addr add 11.0.0.2/32 dev lo
fi
# Keep the same Worker and publication alive across the VIP outage and
# restoration so the test can confirm the fate of the previous receipt.
docker exec -e "FUGUE_TEST_ISOLATED_ORIGIN_SERVICE=$ip:8080" -e "FUGUE_TEST_ISOLATED_ORIGIN_POD=$new_pod" \
  -e "FUGUE_TEST_ISOLATED_ORIGIN_FAULT=$namespace" -e "FUGUE_TEST_CADDY_BINARY=$caddy_binary" \
  -e "FUGUE_TEST_VIP_OBSERVER_BINARY=$observer_binary" \
  "$node" "$test_path" -test.run '^TestOriginVIPIsolatedCluster$' -test.v -test.timeout=90s
if [[ -n "$caddy_binary" ]]; then
  [[ "$(kube -n "$namespace" exec "$new_pod" -- cat /tmp/stream-attempts)" == 'start' ]]
  echo 'isolated origin: the streaming POST executed exactly once'
fi
[[ "$(dns_packets)" == "$dns_before" ]]
echo 'isolated Worker run: no UDP or TCP DNS queries during actual VIP dispatch and fault recovery'

# Recreate the same Deployment and template, leaving its old revision VIP
# in place. The new Ready Pod must serve the ordinary Service but not the
# old revision Service, even if Kubernetes reuses the template hash.
kube -n "$namespace" delete deploy/sample-origin --cascade=foreground --wait=true --timeout=40s
install_fixture_deployment
kube -n "$namespace" rollout status deploy/sample-origin --timeout=60s
reconstructed_pod=$(kube -n "$namespace" get pods -l app=sample-origin -o json |
  jq -er '[.items[] | select(.metadata.deletionTimestamp == null)] | if length == 1 then .[0].metadata.name else error("expected one reconstructed Pod") end')
reconstructed_uid=$(cohort "$reconstructed_pod")
[[ "$reconstructed_uid" != "$rs_uid" ]]
kube -n "$namespace" expose deploy/sample-origin --name=reconstructed-origin --port=8080 --target-port=8080
fresh_ip=$(kube -n "$namespace" get svc reconstructed-origin -o jsonpath='{.spec.clusterIP}')
[[ "$fresh_ip" != "$ip" ]]
wait_vip "$reconstructed_pod" "$fresh_ip"
kube -n "$namespace" get endpointslices -l kubernetes.io/service-name=fugue-origin-sample -o json |
  jq -e 'all(.items[]; all(.endpoints[]?; .conditions.ready != true))' >/dev/null
if docker exec "$node" wget -T 3 -qO- "http://$ip:8080/"; then
  echo 'Old revision VIP reached a workload after its Deployment was reconstructed' >&2
  exit 1
fi
echo 'reconstructed origin is Ready on its own Service and unreachable through the old revision VIP'

# Exercise real allocator reuse, not just a different Service object with a
# synthetic IP. Keep the terminating Service throughout the lease + skew window.
foreign_namespace="$namespace-foreign"
kube create namespace "$foreign_namespace"
install_fixture_deployment "$foreign_namespace" foreign-tenant
kube -n "$foreign_namespace" rollout status deploy/sample-origin --timeout=60s
foreign_pod=$(kube -n "$foreign_namespace" get pods -l app=sample-origin -o jsonpath='{.items[0].metadata.name}')
foreign_service() {
  kube -n "$foreign_namespace" create "$@" -f - <<YAML
apiVersion: v1
kind: Service
metadata:
  name: foreign-origin
spec:
  clusterIP: "$ip"
  selector:
    app: sample-origin
    fugue.pro/tenant-id: foreign-tenant
  ports:
    - port: 8080
      targetPort: 8080
YAML
}
lease_until=$(python3 -c 'from datetime import datetime, timedelta, timezone; print((datetime.now(timezone.utc) + timedelta(seconds=50)).strftime("%Y-%m-%dT%H:%M:%SZ"))')
lease_release_at=$(python3 -c 'from datetime import datetime; import sys; print(int(datetime.fromisoformat(sys.argv[1]).timestamp()) + 31)' "$lease_until")
issuer() { kube --as=system:serviceaccount:fugue-system:fugue-fugue-control-plane-sa --as-group=system:masters "$@"; }
service_uid=$(kube -n "$namespace" get svc fugue-origin-sample -o jsonpath='{.metadata.uid}')
issuer -n "$namespace" patch svc fugue-origin-sample --type=merge \
  -p "{\"metadata\":{\"annotations\":{\"fugue.pro/origin-service-vip-until\":\"$lease_until\"},\"finalizers\":[\"fugue.pro/origin-service-vip\"]}}"
kube -n "$namespace" delete svc fugue-origin-sample --wait=false
kube -n "$namespace" get svc fugue-origin-sample -o json | jq -e --arg until "$lease_until" \
  '.metadata.deletionTimestamp != null and .metadata.annotations["fugue.pro/origin-service-vip-until"] == $until' >/dev/null
if refused=$(foreign_service 2>&1); then
  echo 'The allocator reassigned a VIP held by a terminating Service' >&2
  exit 1
fi
[[ "$refused" == *'provided IP is already allocated'* ]]
reuse_gate="/tmp/$namespace-reuse"
docker exec -e "FUGUE_TEST_REUSED_ORIGIN_VIP=$ip" -e "FUGUE_TEST_RETIRED_ORIGIN_UID=$service_uid" \
  -e "FUGUE_TEST_RETIRED_ORIGIN_EXPIRY=$lease_until" -e "FUGUE_TEST_ORIGIN_REUSE_GATE=$reuse_gate" "$node" "$test_path" \
  -test.run '^TestOriginVIPColdStartRejectsReusedAddress$' -test.v -test.timeout=105s &
reuse_test=$!
for ((i=0;i<8;i++)); do
  docker exec "$node" test -f "$reuse_gate.cached" && break
  kill -0 "$reuse_test"
  sleep 1
done
docker exec "$node" test -f "$reuse_gate.cached"
while [[ "$(date +%s)" -lt "$lease_release_at" ]]; do sleep 1; done
# The collector's lease/clock calculation is covered by TestServiceLeaseSurvivesDeletionAndRejectsReissuance.
issuer -n "$namespace" patch svc fugue-origin-sample --type=merge \
  -p '{"metadata":{"annotations":{"fugue.pro/origin-service-vip-until":null},"finalizers":[]}}'
kube -n "$namespace" wait --for=delete service/fugue-origin-sample --timeout=20s
foreign_service
wait_vip "$foreign_pod" "$ip"
docker exec "$node" touch "$reuse_gate"
wait "$reuse_test"
[[ "$(dns_packets)" == "$dns_before" ]]
echo 'reused VIP reached another tenant; a restarted Worker with an old signed snapshot made zero connections to it'
