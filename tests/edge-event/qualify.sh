#!/usr/bin/env bash
# The Linux host package must contain the exact proxy used in this test.
# The test process, its proxy and the synthetic origin share loopback only.
set -euo pipefail
report=${1:?supply a new evidence directory}
mkdir "$report"
report=$(cd "$report" && pwd)
python3 -B tests/edge-event/test_reconcile.py
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git rev-parse HEAD > "$report/revision"
go version > "$report/toolchain"
arch=$(docker version --format '{{.Server.Arch}}')
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -c -trimpath -o "$tmp/event.test" ./internal/edge
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -c -trimpath -o "$tmp/manager.test" ./internal/edgehost
if [[ -n "${HAPROXY_ARCHIVE:-}" ]]; then
  cp "$HAPROXY_ARCHIVE" "$tmp/source.tgz"
else
  curl --fail --silent --show-error --location --max-time 100 \
    https://www.haproxy.org/download/3.2/src/haproxy-3.2.29.tar.gz -o "$tmp/source.tgz"
fi
image=$(docker build -q - <<'EOF'
FROM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2
RUN apk add --no-cache build-base openssl-dev=3.5.10-r0 openssl-libs-static=3.5.10-r0 lua5.4-dev=5.4.8-r0 linux-headers pcre2-dev=10.49-r0 pcre2-static=10.49-r0
EOF
)
echo "$image" >> "$report/toolchain"
docker run --rm --network none "$image" cat /lib/apk/db/installed | awk '/^P:/{p=substr($0,3)} /^V:/{print p,substr($0,3)}' | sort >> "$report/toolchain"
docker run --rm --network none --cap-drop ALL --security-opt no-new-privileges \
  --user "$(id -u):$(id -g)" -v "$PWD/tests/edge-event:/lab:ro" -v "$tmp:/work" \
  "$image" sh /lab/build.sh /work/source.tgz /work/haproxy > "$report/build.log" 2>&1
(cd "$tmp" && sha256sum source.tgz event.test manager.test haproxy) > "$report/checksums"
docker run --rm --network none --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp:rw,nosuid,nodev --user "$(id -u):$(id -g)" --memory=512m \
  -v "$tmp:/work:ro" -e FUGUE_TEST_HAPROXY_BINARY=/work/haproxy \
  "$image" /work/event.test -test.v=test2json -test.timeout=2m \
  -test.run '^Test(Event|StandaloneHostConfigRemovesClusterCaddyProxyProtocol|TrafficServingReportsOnlyDurablyAppliedAndProbedRelease|HostMixedFlowBudgets|HostPlatformCertificateScope|HostReadinessChecksListenerAndAuthorizedLeaf|ServiceGateway|UploadReleaseTracksFinalReadAndNotResponse|DelayedTransportReadCannotReleaseAnotherStream|EdgeFlowCancelGrantRace)' \
  | go tool test2json -t -p fugue/internal/edge | tee "$report/events.jsonl"
jq -se 'any(.[]; .Test == "TestEventPlaneLoopback" and .Action == "pass")
  and any(.[]; .Test == "TestEventQUICReturnsCreditWhileResponsesStayOpen" and .Action == "pass")
  and any(.[]; .Test == "TestEventSlowReadLeavesWorkerProgress" and .Action == "pass")
  and any(.[]; .Test == "TestEventRetireHostConnections" and .Action == "pass")
  and any(.[]; .Test == "TestEventHostWorker" and .Action == "pass")
  and any(.[]; .Test == "TestEventWorkerSocketLifetime" and .Action == "pass")
  and any(.[]; .Test == "TestEventHostHandoff" and .Action == "pass")
  and any(.[]; .Test == "TestStandaloneHostConfigRemovesClusterCaddyProxyProtocol" and .Action == "pass")
  and any(.[]; .Test == "TestTrafficServingReportsOnlyDurablyAppliedAndProbedRelease/host-enroll" and .Action == "pass")
  and any(.[]; .Test == "TestTrafficServingReportsOnlyDurablyAppliedAndProbedRelease/valid-host" and .Action == "pass")
  and any(.[]; .Test == "TestTrafficServingReportsOnlyDurablyAppliedAndProbedRelease/valid-host-full" and .Action == "pass")
  and all(.[]; .Action != "skip" and .Action != "fail")' "$report/events.jsonl" >/dev/null
bash scripts/package_edge_host.sh "$report" "$tmp/haproxy" "$arch"
docker run --rm --network none --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp:rw,nosuid,nodev --user "$(id -u):$(id -g)" --memory=128m \
  -v "$report:/release:ro" -e FUGUE_TEST_HOST_PACKAGE=/release \
  -v "$tmp:/work:ro" "$image" /work/manager.test -test.v -test.timeout=45s \
  > "$report/manager.log"
