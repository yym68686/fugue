#!/usr/bin/env bash
# Build the test executable and the native body filter outside production.
# The test process, its proxy and the synthetic origin share loopback only.
set -euo pipefail
report=${1:?supply a new evidence directory}
mkdir "$report"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git rev-parse HEAD > "$report/revision"
go version > "$report/toolchain"
arch=$(docker version --format '{{.Server.Arch}}')
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -c -trimpath -o "$tmp/event.test" ./internal/edge
if [[ -n "${HAPROXY_ARCHIVE:-}" ]]; then
  cp "$HAPROXY_ARCHIVE" "$tmp/source.tgz"
else
  curl --fail --silent --show-error --location --max-time 100 \
    https://www.haproxy.org/download/3.2/src/haproxy-3.2.28.tar.gz -o "$tmp/source.tgz"
fi
image=$(docker build -q - <<'EOF'
FROM alpine:3.21@sha256:bc21487101ae47172509130ee1092cc273a831968d64b617776d1f69c81e42ab
RUN apk add --no-cache build-base openssl-dev lua5.4-dev linux-headers pcre2-dev
EOF
)
echo "$image" >> "$report/toolchain"
docker run --rm --network none --cap-drop ALL --security-opt no-new-privileges \
  --user "$(id -u):$(id -g)" -v "$PWD/tests/edge-event:/lab:ro" -v "$tmp:/work" \
  "$image" sh /lab/build.sh /work/source.tgz /work/haproxy > "$report/build.log" 2>&1
(cd "$tmp" && sha256sum source.tgz event.test haproxy) > "$report/checksums"
docker run --rm --network none --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp:rw,nosuid,nodev --user "$(id -u):$(id -g)" --memory=512m \
  -v "$tmp:/work:ro" -e FUGUE_TEST_HAPROXY_BINARY=/work/haproxy \
  "$image" /work/event.test -test.v=test2json -test.timeout=2m \
  -test.run '^Test(Event|UploadReleaseTracksFinalReadAndNotResponse|DelayedTransportReadCannotReleaseAnotherStream|EdgeFlowCancelGrantRace)' \
  | go tool test2json -t -p fugue/internal/edge | tee "$report/events.jsonl"
jq -se 'any(.[]; .Test == "TestEventPlaneLoopback" and .Action == "pass")
  and all(.[]; .Action != "skip" and .Action != "fail")' "$report/events.jsonl" >/dev/null
