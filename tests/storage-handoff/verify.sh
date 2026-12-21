#!/usr/bin/env bash
# Build local fixtures. The actual guest runner has no external network,
# host devices, cluster access, credentials or writable host mounts.
set -euo pipefail
cd "$(dirname "$0")"
if [[ $# != 2 ]] || [[ $2 != capacity && $2 != handover && $2 != delayed && $2 != extents ]]; then
    echo 'usage: bash verify.sh LOCAL_DEBIAN_FIXTURE_IMAGE capacity|handover|extents|delayed' >&2
    exit 2
fi
image=$(docker image inspect --format '{{.Id}}' "$1")
[[ $(docker image inspect --format '{{.Architecture}}' "$image") == arm64 ]]
tools=$(mktemp -d)
trap 'rm -rf "$tools"' EXIT
chmod 755 "$tools"
(
    cd fixtures
    export CGO_ENABLED=0 GOOS=linux GOARCH=arm64 GOWORK=off
    go build -mod=readonly -trimpath -o "$tools/dirty" ./dirty
    go build -mod=readonly -trimpath -o "$tools/vault" .
)
docker run --rm --pull=never --platform linux/arm64 --network=none --read-only --user 65532:65532 \
    --cap-drop ALL --security-opt=no-new-privileges \
    --tmpfs /work:rw,nosuid,nodev,size=1400m,mode=1777 --tmpfs /tmp:rw,nosuid,nodev,size=96m,mode=1777 \
    -v "$PWD:/lab:ro" -v "$tools:/tools:ro" -w /work --entrypoint /bin/bash "$image" /lab/run.sh "$2"
