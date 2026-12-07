#!/usr/bin/env bash
# Run the exact immutable executable in an isolated container with no volumes.
set -euo pipefail
image=${1:?immutable node-file image reference required}
revision=${2:?exact source revision required}
[[ $# == 2 && $image =~ ^[A-Za-z0-9._/-]+@sha256:[a-f0-9]{64}$ && $revision =~ ^[a-f0-9]{40}$ ]]

docker pull --platform linux/amd64 "$image" >&2
docker image inspect "$image" | jq -e --arg image "$image" --arg rev "$revision" '
  length == 1 and (.[0] |
    .Os == "linux" and .Architecture == "amd64" and
    .Config.User == "65532:65532" and .Config.Entrypoint == ["/fugue-node-file"] and
    .Config.Labels["org.opencontainers.image.revision"] == $rev and
    (.RepoDigests | index($image) != null))' >/dev/null

out=$(mktemp)
trap 'unlink "$out"' EXIT
run=(docker run --rm --network none --read-only --cap-drop ALL --security-opt no-new-privileges --platform linux/amd64 "$image")
"${run[@]}" -help >"$out" 2>&1
grep -F -- '-policy-uid' "$out" >/dev/null
grep -F -- '-client-ca' "$out" >/dev/null

reject() {
  local message=$1
  shift
  if "${run[@]}" "$@" >"$out" 2>&1; then
    echo "Node file image unexpectedly accepted an unsafe startup" >&2
    return 1
  fi
  grep -F -- "$message" "$out" >/dev/null
}
reject "invalid node file address, socket or arguments" -listen 0.0.0.0:19001 -containerd-socket /run/fixture.sock
reject "node file CRI path is not a local socket" -listen 127.0.0.1:19001 -containerd-socket /run/fixture.sock

jq -nc --arg image "$image" --arg revision "$revision" '{
  schema:"fugue.node-file-image-receipt/v1",verified:true,source_revision:$revision,
  image:$image,platform:"linux/amd64",authorizes_deployment:false,
  checks:["immutable-registry-image","default-non-root","actual-linux-entrypoint",
          "wildcard-bind-rejected","missing-local-cri-rejected"]
}'
