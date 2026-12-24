#!/bin/sh
# Only this unprivileged job has source and compiler cache access. A separate
# network-isolated Pod tests the same archive that the publisher later reads.
set -eu
output=$1
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
python3 -B tests/edge-event/test_reconcile.py
arch=$(go env GOARCH)
test "$(go env GOOS)" = linux
python3 -B -m deploy.native.proxy "$dir" "$arch"
git rev-parse HEAD > "$dir/revision"
go version > "$dir/toolchain"
go test -c -trimpath -o "$dir/event.test" ./internal/edge
go test -c -trimpath -o "$dir/manager.test" ./internal/edgehost
(cd "$dir" && sha256sum haproxy-source.tar.gz event.test manager.test haproxy >checksums)
bash scripts/package_edge_host.sh "$dir" "$dir/haproxy" "$arch"
tar -cf "$output/qualification.tar" -C "$dir" revision toolchain checksums haproxy-source.tar.gz \
  event.test manager.test haproxy "edge-host-linux-$arch.tar.gz" manifest.json package.sha256 verified-manifest.sha256
