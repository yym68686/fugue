#!/usr/bin/env bash
# Run only on a disposable Linux development/hosted CI runner. Creates no
# host interfaces or external routes; invokes no Kubernetes or release writer.
set -euo pipefail

if [[ $(uname -s) != Linux ]]; then
  echo 'Edge relay network rehearsal requires disposable Linux with iproute2' >&2
  exit 2
fi
command -v ip >/dev/null
sudo -n true
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
dir="$(mktemp -d "${TMPDIR:-/tmp}/fugue-origin-relay.XXXXXXXX")"
suffix="${dir##*.}"
source_ns="fugue-relay-a-$suffix"
peer_ns="fugue-relay-b-$suffix"
origin_ns="fugue-relay-o-$suffix"
namespaces=()
host_files=()
children=()
phase='build synthetic fixture'
cleanup() {
  local rc=$? ns path pid
  trap - EXIT
  touch "$dir/stop"
  for pid in "${children[@]}"; do
    wait "$pid" || rc=1
  done
  for ns in "${namespaces[@]}"; do
    sudo -n ip netns del "$ns" || rc=1
  done
  for path in "${host_files[@]}"; do
    sudo -n rm -- "$path/hosts" || rc=1
    sudo -n rmdir -- "$path" || rc=1
  done
  if (( rc != 0 )); then
    printf 'Edge origin relay rehearsal failed during: %s\n' "$phase" >&2
    for path in "$dir/egress.log" "$dir/origin.log"; do
      if [[ -f "$path" ]]; then sed -n '1,120p' "$path"; fi
    done
  fi
  # All files below this newly allocated lab-only path are synthetic.
  rm -r -- "$dir"
  exit "$rc"
}
trap cleanup EXIT

cd "$root"
CGO_ENABLED=0 go test -c -o "$dir/rehearsal.test" ./internal/edge

# Exercise the client-facing leg with the same Caddy binary as the Worker.
# Keep this in an offline container before any relay material is generated.
phase='verify host isolation, route proofs, HTTP/2, HTTP/3 and backpressure with the release proxy'
caddy_image=$(awk '/^FROM docker.io\/library\/caddy:.* AS caddy$/ {print $2}' Dockerfile.edge)
[[ "$caddy_image" =~ ^docker\.io/library/caddy:[^@]+@sha256:[0-9a-f]{64}$ ]]
docker run --rm --network none --memory 1g --cpus 2 \
  -v "$dir/rehearsal.test:/rehearsal.test:ro" -e FUGUE_TEST_CADDY_BINARY=/usr/bin/caddy \
  "$caddy_image" /rehearsal.test -test.v -test.timeout=60s \
  -test.run '^Test(EdgeHTTP3|EdgeFlow|RealCaddy|RejectedRouteProofReleasesBackendAffinity|GatewayProjectedDispatch)'

phase='generate private relay material'
FUGUE_RELAY_REHEARSAL_ROLE=material FUGUE_RELAY_REHEARSAL_DIR="$dir" \
  "$dir/rehearsal.test" -test.run '^TestOriginRelayPrivateNetworkRehearsal$' -test.timeout=10s

phase='create isolated namespaces'
for ns in "$source_ns" "$peer_ns" "$origin_ns"; do
  sudo -n ip netns add "$ns"
  namespaces+=("$ns")
  sudo -n ip -n "$ns" link set lo up
done
phase='attach private fixture interfaces'
sudo -n ip -n "$source_ns" link add to-peer type veth peer name to-source netns "$peer_ns"
sudo -n ip -n "$peer_ns" link add to-origin type veth peer name to-peer netns "$origin_ns"
while read -r ns link addr; do
  sudo -n ip -n "$ns" address add "$addr" dev "$link"
  sudo -n ip -n "$ns" link set "$link" up
done <<EOF
$source_ns to-peer 10.231.1.1/30
$peer_ns to-source 10.231.1.2/30
$peer_ns to-origin 10.231.2.1/30
$origin_ns to-peer 10.231.2.2/30
EOF
phase='install isolated hosts resolution'
# ip netns exec consults this directory, but ip netns add does not create it.
# A fresh hosted runner may have no per-namespace DNS overrides yet.
sudo -n mkdir -p -- /etc/netns
for ns in "$source_ns" "$peer_ns"; do
  path="/etc/netns/$ns"
  sudo -n mkdir -m 0755 -- "$path"
  host_files+=("$path")
  printf '10.231.2.2 origin.rehearsal.svc.cluster.local\n' | sudo -n tee "$path/hosts" >/dev/null
done
phase='verify no external route'
for ns in "${namespaces[@]}"; do
  if [[ -n "$(sudo -n ip -n "$ns" route show default)" || -n "$(sudo -n ip -n "$ns" -6 route show default)" ]]; then
    echo "unexpected external route in fixture namespace" >&2
    exit 1
  fi
done

run_role() {
  sudo -n ip netns exec "$1" /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin \
    GODEBUG=netdns=go FUGUE_RELAY_REHEARSAL_ROLE="$2" FUGUE_RELAY_REHEARSAL_DIR="$dir" \
    "$dir/rehearsal.test" -test.v -test.run '^TestOriginRelayPrivateNetworkRehearsal$' -test.timeout="$3"
}
phase='run origin probes, forward and withdraw'
run_role "$origin_ns" origin 105s >"$dir/origin.log" 2>&1 &
children+=("$!")
run_role "$peer_ns" egress 105s >"$dir/egress.log" 2>&1 &
children+=("$!")
run_role "$source_ns" ingress 90s
