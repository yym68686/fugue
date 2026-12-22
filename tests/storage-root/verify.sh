#!/bin/bash
# Only the in-memory guest has synthetic disks. No host devices or mounts.
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/src" "$work/lab"
cp internal/api/internal/nodeinstaller/{storage_capacity_observer,node_storage,node_storage_account,node_storage_root}.py "$work/src/"
cp tests/storage-root/{check.py,guest-disk.sh,init,run.sh} "$work/lab/"
cp tests/storage-handoff/bundle.py tests/storage-root/Dockerfile "$work/"
DOCKER_BUILDKIT=1 docker build --iidfile "$work/image.id" "$work"
docker run --rm --pull=never --network=none --read-only --cap-drop ALL \
    --security-opt=no-new-privileges --user 65532:65532 \
    --tmpfs /work:rw,nosuid,nodev,size=1920m,mode=1777 \
    --tmpfs /tmp:rw,nosuid,nodev,size=96m,mode=1777 \
    -w /work "$(cat "$work/image.id")" | tee "$work/guest.log"
FUGUE_ROOT_LAB_LOG="$work/guest.log" go test -count=1 -v ./tests/storage-root
