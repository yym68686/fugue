#!/usr/bin/env bash
# Only unpublished K3s containers created here receive test credentials and
# the network partition. No ambient kubeconfig or cluster CA key is used.
set -euo pipefail
umask 077
mode=${1:-mtls}
case "$mode" in mtls|token) ;; *) echo "usage: $0 [mtls|token]" >&2; exit 2 ;; esac
fixture=$(mktemp -d "${TMPDIR:-/tmp}/fugue-kubelet-metrics.XXXXXXXX")
fixture=$(cd "$fixture" && pwd -P)
name="fugue-kubelet-metrics-${fixture##*.}"
name=$(tr '[:upper:]' '[:lower:]' <<<"$name")
server="$name-server"
worker="$name-worker"
image=rancher/k3s@sha256:8262ca99a558dca0c0437443421986480b2359f9118f2371359f88a41514522f
server_id= worker_id= network_id=

cleanup() {
  local rc=$?
  if [[ -n "$worker_id" ]]; then
    if (( rc != 0 )); then docker logs --tail 20 "$worker_id" >&2 || true; fi
    docker rm -fv "$worker_id" >/dev/null || true
  fi
  if [[ -n "$server_id" ]]; then docker rm -fv "$server_id" >/dev/null || true; fi
  if [[ -n "$network_id" ]]; then docker network rm "$network_id" >/dev/null || true; fi
  for file in kubelet-metrics.test server-ca.crt metrics-ca.crt metrics-ca.key client.ext warm.crt warm.key warm.csr cold.crt cold.key cold.csr; do
    if [[ -f "$fixture/$file" ]]; then rm -- "$fixture/$file"; fi
  done
  if [[ -d "$fixture/probe" ]]; then
    for file in kubelet-metrics.test server-ca.crt warm.crt warm.key cold.crt cold.key warm.token cold.token; do
      if [[ -f "$fixture/probe/$file" ]]; then rm -- "$fixture/probe/$file"; fi
    done
    rmdir -- "$fixture/probe"
  fi
  rmdir -- "$fixture"
  exit "$rc"
}
trap cleanup EXIT

case "$(docker info --format '{{.Architecture}}')" in
  aarch64|arm64) arch=arm64 ;;
  x86_64|amd64) arch=amd64 ;;
  *) exit 1 ;;
esac
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -c -o "$fixture/kubelet-metrics.test" ./cmd/fugue-etcd-metrics-relay
worker_mount=() worker_auth_args=()
if [[ "$mode" == mtls ]]; then
  openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 1 \
    -subj '/CN=disposable metrics client CA' -addext 'basicConstraints=critical,CA:TRUE,pathlen:0' \
    -addext 'keyUsage=critical,keyCertSign' -keyout "$fixture/metrics-ca.key" -out "$fixture/metrics-ca.crt" 2>/dev/null
  printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\n' >"$fixture/client.ext"
  for user in warm cold; do
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -subj "/CN=fixture-metrics-$user" \
      -keyout "$fixture/$user.key" -out "$fixture/$user.csr" 2>/dev/null
    openssl x509 -req -days 1 -CA "$fixture/metrics-ca.crt" -CAkey "$fixture/metrics-ca.key" \
      -set_serial "0x$(openssl rand -hex 12)" -extfile "$fixture/client.ext" \
      -in "$fixture/$user.csr" -out "$fixture/$user.crt" 2>/dev/null
  done
  worker_mount=(--mount "type=bind,src=$fixture/metrics-ca.crt,dst=/fixture-metrics-ca.crt,readonly")
  worker_auth_args=(--kubelet-arg=client-ca-file=/fixture-metrics-ca.crt)
fi

network_id=$(docker network create "$name")
export K3S_TOKEN
K3S_TOKEN=$(openssl rand -hex 32)
if [[ "${GITHUB_ACTIONS:-}" == true ]]; then echo "::add-mask::$K3S_TOKEN"; fi
server_id=$(docker run -d --privileged --network "$network_id" --name "$server" --hostname "$server" \
  --label fugue.test.kubelet-metrics=disposable --tmpfs /run --tmpfs /var/run -e K3S_TOKEN "$image" server \
  --disable=traefik,servicelb,metrics-server)
worker_id=$(docker run -d --privileged --network "$network_id" --name "$worker" --hostname "$worker" \
  --label fugue.test.kubelet-metrics=disposable --tmpfs /run --tmpfs /var/run -e K3S_TOKEN \
  ${worker_mount[@]+"${worker_mount[@]}"} \
  -e "K3S_URL=https://$server:6443" "$image" agent \
  ${worker_auth_args[@]+"${worker_auth_args[@]}"} \
  --kubelet-arg=authorization-webhook-cache-authorized-ttl=75s)
unset K3S_TOKEN
for id in "$server_id" "$worker_id"; do
  [[ "$(docker inspect -f '{{len .HostConfig.PortBindings}}' "$id")" == 0 ]]
done
kube() { docker exec -i "$server_id" kubectl --kubeconfig=/etc/rancher/k3s/k3s.yaml --request-timeout=10s "$@"; }
for ((i=0; i<60; i++)); do
  if kube --request-timeout=3s get nodes -o json 2>/dev/null |
    jq -e --arg s "$server" --arg w "$worker" '([.items[].metadata.name]|sort) == ([$s,$w]|sort)' >/dev/null; then
    break
  fi
  sleep 2
done
kube --request-timeout=100s wait "node/$server" "node/$worker" --for=condition=Ready --timeout=90s
docker cp "$server_id:/var/lib/rancher/k3s/server/tls/server-ca.crt" "$fixture/server-ca.crt"
mkdir "$fixture/probe"
mv "$fixture/kubelet-metrics.test" "$fixture/server-ca.crt" "$fixture/probe/"
if [[ "$mode" == mtls ]]; then
  for file in warm.crt warm.key cold.crt cold.key; do
    mv "$fixture/$file" "$fixture/probe/$file"
  done
  subjects='- {kind: User, apiGroup: rbac.authorization.k8s.io, name: fixture-metrics-warm}
- {kind: User, apiGroup: rbac.authorization.k8s.io, name: fixture-metrics-cold}'
  cold_subject=fixture-metrics-cold
else
  for user in warm cold; do
    kube create serviceaccount "fixture-metrics-$user" -n default
    kube create token "fixture-metrics-$user" -n default --duration=10m >"$fixture/probe/$user.token"
  done
  subjects='- {kind: ServiceAccount, namespace: default, name: fixture-metrics-warm}
- {kind: ServiceAccount, namespace: default, name: fixture-metrics-cold}'
  cold_subject=system:serviceaccount:default:fixture-metrics-cold
fi
kube create -f - <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: {name: fixture-kubelet-metrics}
rules:
- apiGroups: [""]
  resources: ["nodes/metrics"]
  resourceNames: ["$worker"]
  verbs: ["get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: fixture-kubelet-metrics}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: fixture-kubelet-metrics}
subjects:
$subjects
EOF
kube --as="$cold_subject" auth can-i get "nodes/$worker" --subresource=metrics --quiet
if kube --as="$cold_subject" auth can-i get "nodes/$server" --subresource=metrics --quiet; then
  echo "The scrape role authorized another node." >&2
  exit 1
fi
server_ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$server_id")
worker_ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$worker_id")
[[ "$server_ip" =~ ^[0-9.]+$ && "$worker_ip" =~ ^[0-9.]+$ && "$server_ip" != "$worker_ip" ]]
probe() {
  docker run --rm --network "$network_id" --cap-drop ALL --security-opt no-new-privileges --read-only \
    --mount "type=bind,src=$fixture/probe,dst=/fixture,readonly" \
    -e "FUGUE_TEST_FIXTURE_KUBELET_IP=$worker_ip" -e "FUGUE_TEST_FIXTURE_KUBELET_PHASE=$1" \
    -e "FUGUE_TEST_FIXTURE_KUBELET_AUTH=$mode" \
    --entrypoint /fixture/kubelet-metrics.test "$image" \
    -test.run '^TestDisposableK3sKubeletMetricsAuthorization$' -test.v -test.timeout=115s
}
probe before
docker exec "$worker_id" iptables -I OUTPUT 1 -p tcp -d "$server_ip" --dport 6443 -j REJECT
probe partition
docker exec "$worker_id" iptables -D OUTPUT -p tcp -d "$server_ip" --dport 6443 -j REJECT
probe recovered
