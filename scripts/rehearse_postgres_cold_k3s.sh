#!/usr/bin/env bash
# Only a caller-created local K3s Docker container with the fixture label may
# receive this test. The runner's Role cannot read other namespaces.
set -euo pipefail
server="${1:?disposable K3s Docker container required}"
worker="${2:?node name of its second disposable K3s container required}"
fixture_label=${FUGUE_COLD_FIXTURE_LABEL:-disposable}
[[ "$fixture_label" == disposable || "$fixture_label" =~ ^[0-9]{10}$ ]]
[[ "$server" =~ ^fugue-cold-copy-rehearsal-[a-zA-Z0-9-]+$ ]]
[[ "$worker" =~ ^fugue-cold-copy-fixture-[a-z0-9-]+$ ]]
for node in "$server" "$worker"; do
  [[ "$(docker inspect -f '{{index .Config.Labels "fugue.test.postgres-cold"}}' "$node")" == "$fixture_label" ]]
  [[ "$(docker inspect -f '{{len .HostConfig.PortBindings}}' "$node")" == 0 ]]
  [[ "$(docker inspect -f '{{.HostConfig.NetworkMode}}' "$node")" != host ]]
done
image="$(jq -er '.candidateReceipt.baked_postgres_verification.postgres_base | strings | select(test("@sha256:[a-f0-9]{64}$"))' deploy/environments/production/cnpg-controller/release.json)"
arch=$(docker exec "$server" uname -m)
case "$arch" in aarch64) arch=arm64 ;; x86_64) arch=amd64 ;; *) exit 1 ;; esac
ns=fugue-cold-copy-fixture
kube() { docker exec -i "$server" kubectl "$@"; }
source_node=$(kube get nodes -l node-role.kubernetes.io/control-plane -o json | jq -er '.items|if length==1 then .[0].metadata.name else error("requires one isolated control node") end')
[[ "$source_node" == "$server" && "$source_node" != "$worker" ]]
kube get nodes -o json | jq -e --arg server "$server" --arg worker "$worker" \
  '([.items[].metadata.name]|sort) == ([$server,$worker]|sort)' >/dev/null
kube wait "node/$worker" --for=condition=Ready --timeout=60s
fixture=$(mktemp -d "${TMPDIR:-/tmp}/fugue-cold-k3s.XXXXXXXX")
cleanup() {
  rc=$?
  if (( rc != 0 )); then kube -n "$ns" get pod,pvc -o wide >&2 || true; fi
  if [[ -f "$fixture/cold.test" ]]; then rm -- "$fixture/cold.test"; fi
  rmdir -- "$fixture" || true
  exit "$rc"
}
trap cleanup EXIT
# Intentionally abort on an existing namespace: never attach testing to
# another run's source or seed objects.
kube create namespace "$ns"
kube -n "$ns" apply -f - <<EOF
apiVersion: v1
kind: ServiceAccount
metadata: {name: fixture-runner}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: fixture-runner}
rules:
- apiGroups: [""]
  resources: ["pods", "persistentvolumeclaims"]
  verbs: ["get", "create", "patch", "delete"]
- apiGroups: [""]
  resources: ["pods/exec"]
  verbs: ["create"]
- apiGroups: [""]
  resources: ["pods/log"]
  verbs: ["get"]
- apiGroups: [""]
  resources: ["secrets"]
  verbs: ["create"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: fixture-runner}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: fixture-runner}
subjects:
- {kind: ServiceAccount, name: fixture-runner, namespace: $ns}
---
apiVersion: v1
kind: Pod
metadata: {name: cold-copy-source}
spec:
  automountServiceAccountToken: false
  restartPolicy: Never
  nodeSelector: {kubernetes.io/hostname: "$source_node"}
  securityContext: {runAsUser: 26, runAsGroup: 26, fsGroup: 26}
  containers:
  - name: postgres
    image: $image
    command:
    - sh
    - -ec
    - |
      initdb -D /fixture/pgdata -A trust --no-locale
      pg_ctl -D /fixture/pgdata -l /fixture/postgres.log -o "-c listen_addresses='' -k /fixture" -w start
      psql -h /fixture -d postgres -v ON_ERROR_STOP=1 -c 'CREATE TABLE fixture_rows (id int PRIMARY KEY, payload text); CHECKPOINT;'
      psql -h /fixture -d postgres -v ON_ERROR_STOP=1 -c 'INSERT INTO fixture_rows SELECT i, md5(i::text) FROM generate_series(1,1000) AS i;'
      pg_ctl -D /fixture/pgdata -m immediate -w stop
      touch /fixture/prepared
      exec sleep 600
    readinessProbe: {exec: {command: ["test", "-f", "/fixture/prepared"]}, periodSeconds: 1}
    volumeMounts: [{name: source-data, mountPath: /fixture}]
  volumes: [{name: source-data, emptyDir: {}}]
---
apiVersion: v1
kind: Pod
metadata: {name: cold-copy-runner}
spec:
  serviceAccountName: fixture-runner
  restartPolicy: Never
  nodeSelector: {kubernetes.io/hostname: "$source_node"}
  containers:
  - name: runner
    image: $image
    securityContext: {runAsUser: 26, runAsGroup: 26, allowPrivilegeEscalation: false}
    command: ["sleep", "600"]
    env:
    - {name: FUGUE_COLD_DISPOSABLE_K3S, value: "1"}
    - {name: FUGUE_COLD_FIXTURE_WORKER, value: "$worker"}
EOF
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -c -o "$fixture/cold.test" ./internal/controller
kube -n "$ns" wait pod/cold-copy-source pod/cold-copy-runner --for=condition=Ready --timeout=180s
kube -n "$ns" exec -i cold-copy-runner -- sh -ec 'umask 077; cp /dev/stdin /tmp/fugue-cold.test; chmod 0700 /tmp/fugue-cold.test; exec /tmp/fugue-cold.test -test.v -test.run "^TestColdDirectAcrossFixtureNodes$" -test.timeout=5m' <"$fixture/cold.test"
