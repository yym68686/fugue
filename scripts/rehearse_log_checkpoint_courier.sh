#!/usr/bin/env bash
# Smoke-test the maintenance binary on two unpublished, disposable Docker
# nodes. This fixture owns no Kubernetes or production credentials.
set -euo pipefail
umask 077
tmp=$(mktemp -d "${TMPDIR:-/tmp}/fugue-log-courier.XXXXXXXX")
name="fugue-log-courier-${tmp##*.}"
sender= receiver= network=
cleanup() {
  local rc=$?
  if [[ -n "$receiver" ]]; then docker rm -fv "$receiver" >/dev/null || true; fi
  if [[ -n "$sender" ]]; then
    if (( rc != 0 )); then docker logs --tail 25 "$sender" >&2 || true; fi
    docker rm -fv "$sender" >/dev/null || true
  fi
  if [[ -n "$network" ]]; then docker network rm "$network" >/dev/null || true; fi
  for file in telemetry ca.crt ca.key send.csr receive.csr; do
    if [[ -f "$tmp/$file" ]]; then rm -- "$tmp/$file"; fi
  done
  for side in send receive; do
    for file in tls.crt tls.key peer-ca.crt extensions; do
      if [[ -f "$tmp/$side/$file" ]]; then rm -- "$tmp/$side/$file"; fi
    done
    rmdir -- "$tmp/$side" || true
  done
  if [[ -n "${capsule:-}" && -f "$tmp/source/$capsule" ]]; then rm -- "$tmp/source/$capsule"; fi
  if [[ -n "${capsule:-}" && -f "$tmp/target/$capsule" ]]; then rm -- "$tmp/target/$capsule"; fi
  if [[ -f "$tmp/target/.writer.lock" ]]; then rm -- "$tmp/target/.writer.lock"; fi
  rmdir -- "$tmp/source" "$tmp/target" "$tmp" || true
  exit "$rc"
}
trap cleanup EXIT
mkdir "$tmp/send" "$tmp/receive" "$tmp/source" "$tmp/target"
tmp=$(cd "$tmp" && pwd -P)
image=rancher/k3s@sha256:8262ca99a558dca0c0437443421986480b2359f9118f2371359f88a41514522f
case "$(docker info --format '{{.Architecture}}')" in
  aarch64|arm64) arch=arm64 ;;
  x86_64|amd64) arch=amd64 ;;
  *) exit 1 ;;
esac
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go build -trimpath -o "$tmp/telemetry" ./cmd/fugue-telemetry-agent
openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 1 \
  -subj '/CN=local courier fixture CA' -addext 'basicConstraints=critical,CA:TRUE,pathlen:0' \
  -addext 'keyUsage=critical,keyCertSign' -keyout "$tmp/ca.key" -out "$tmp/ca.crt" 2>/dev/null
for side in send receive; do
  usage=serverAuth
  [[ "$side" != receive ]] || usage=clientAuth
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc \
    -subj "/CN=$side.fixture.invalid" -keyout "$tmp/$side/tls.key" -out "$tmp/$side.csr" 2>/dev/null
  printf 'subjectAltName=DNS:%s.fixture.invalid\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=%s\n' "$side" "$usage" >"$tmp/$side/extensions"
  openssl x509 -req -days 1 -CA "$tmp/ca.crt" -CAkey "$tmp/ca.key" \
    -set_serial "0x$(openssl rand -hex 12)" -extfile "$tmp/$side/extensions" \
    -in "$tmp/$side.csr" -out "$tmp/$side/tls.crt" 2>/dev/null
  cp "$tmp/ca.crt" "$tmp/$side/peer-ca.crt"
done
progress='{"v":1,"s":{}}'
digest() { openssl dgst -sha256 -r | awk '{print $1}'; }
pointer="a:$(printf %s "$progress" | digest)"
binding=$(jq -nc --arg p "$pointer" \
  '{lease_uid:"fixture-lease-uid",resource_version:"1",pointer:$p,node_name:"fixture-node",node_uid:"fixture-node-uid"}')
capsule="cohort-seed-$(printf %s "$binding" | digest).json"
jq -ncj --argjson binding "$binding" --argjson progress "$progress" \
  '{version:1,binding:$binding,progress:$progress}' >"$tmp/source/$capsule"
common=(fixture-lease-uid 1 "$pointer" fixture-node fixture-node-uid)

network=$(docker network create "$name")
# Hosted runners build and own the private (0700/0600) fixtures as an
# unprivileged UID. Match that owner in both containers rather than granting
# root DAC override or widening access to the leaf keys and checkpoint.
owner="$(id -u):$(id -g)"
sender=$(docker run -d --network "$network" --name "$name-sender" --label fugue.test.log-courier=disposable \
  --user "$owner" --cap-drop ALL --security-opt no-new-privileges --read-only \
  --mount "type=bind,src=$tmp/telemetry,dst=/telemetry,readonly" \
  --mount "type=bind,src=$tmp/source,dst=/checkpoint,readonly" \
  --mount "type=bind,src=$tmp/send,dst=/tls,readonly" \
  --entrypoint /bin/sh "$image" -ec 'exec /telemetry serve-log-checkpoint-capsule /checkpoint "$(hostname -i | awk '\''{print $1}'\''):19443" /tls send.fixture.invalid receive.fixture.invalid "$@"' fixture "${common[@]}")
address="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$sender"):19443"
receiver=$(docker create --network "$network" --name "$name-receiver" --label fugue.test.log-courier=disposable \
  --user "$owner" --cap-drop ALL --security-opt no-new-privileges --read-only \
  --mount "type=bind,src=$tmp/telemetry,dst=/telemetry,readonly" \
  --mount "type=bind,src=$tmp/target,dst=/checkpoint" \
  --mount "type=bind,src=$tmp/receive,dst=/tls,readonly" \
  --entrypoint /telemetry "$image" fetch-log-checkpoint-capsule /checkpoint "$address" /tls receive.fixture.invalid send.fixture.invalid "${common[@]}")
for id in "$sender" "$receiver"; do
  [[ "$(docker inspect -f '{{len .HostConfig.PortBindings}}' "$id")" == 0 ]]
done
for i in 1 2 3 4 5; do
  if docker start -a "$receiver"; then break; fi
  [[ "$i" != 5 ]] || exit 1
  sleep 1
done
cmp "$tmp/source/$capsule" "$tmp/target/$capsule"
echo "Exact cursor capsule copied between two isolated containers over private mTLS."
