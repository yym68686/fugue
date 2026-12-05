#!/usr/bin/env bash
# Run solely against a local, labelled, port-unpublished embedded-etcd fixture.
set -euo pipefail
server="${1:?disposable K3s Docker container name required}"
[[ "$server" =~ ^fugue-metrics-disposable-[a-zA-Z0-9-]+$ ]]
[[ "$(docker inspect -f '{{index .Config.Labels "fugue.test.metrics-relay"}}' "$server")" == disposable ]]
[[ "$(docker inspect -f '{{len .HostConfig.PortBindings}}' "$server")" == 0 ]]
image="$(docker inspect -f '{{.Config.Image}}' "$server")"
[[ "$image" =~ ^rancher/k3s@sha256:[0-9a-f]{64}$ ]]
host="$(docker inspect -f '{{with index .NetworkSettings.Networks "bridge"}}{{.IPAddress}}{{end}}' "$server")"
[[ -n "$host" ]]
docker exec "$server" kubectl get --raw /readyz >/dev/null
case "$(docker exec "$server" uname -m)" in
    aarch64) arch=arm64 ;;
    x86_64) arch=amd64 ;;
    *) exit 1 ;;
esac
dir="$(mktemp -d "${TMPDIR:-/tmp}/fugue-metrics-fixture.XXXXXXXX")"
remote="$(docker exec "$server" mktemp -d /tmp/fugue-metrics.XXXXXXXX)"
[[ "$remote" =~ ^/tmp/fugue-metrics\.[a-zA-Z0-9]{8}$ ]]
trap 'docker exec "$server" /bin/sh -ec '"'"'if test -f "$1/pid"; then kill -TERM "$(head -1 "$1/pid")" 2>/dev/null || true; fi'"'"' fixture "$remote"' EXIT
mkdir "$dir/client" "$dir/server"
go env GOOS >/dev/null
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go build -trimpath -o "$dir/server/relay" ./cmd/fugue-etcd-metrics-relay
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -c -o "$dir/client/probe" ./cmd/fugue-etcd-metrics-relay
umask 077
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 1 -subj '/CN=fixture CA' -keyout "$dir/ca.key" -out "$dir/client/ca.crt" 2>/dev/null
for side in server client; do
    name="$side"
    usage=clientAuth
    [[ "$side" != server ]] || { name=relay; usage=serverAuth; }
    [[ "$side" != client ]] || name=scraper
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -subj "/CN=$name.fixture.invalid" -addext "subjectAltName=DNS:$name.fixture.invalid" -addext "extendedKeyUsage=$usage" -keyout "$dir/$side/tls.key" -out "$dir/$side.csr" 2>/dev/null
    openssl x509 -req -copy_extensions copy -days 1 -CA "$dir/client/ca.crt" -CAkey "$dir/ca.key" -in "$dir/$side.csr" -out "$dir/$side/tls.crt" 2>/dev/null
done
cp "$dir/client/ca.crt" "$dir/server/client-ca.crt"
docker cp "$dir/server/." "$server:$remote"
docker exec -d "$server" /bin/sh -ec 'echo "$$" > "$1/pid"; exec "$1/relay" --listen "$2:19443" --tls-cert "$1/tls.crt" --tls-key "$1/tls.key" --client-ca "$1/client-ca.crt" --client-name scraper.fixture.invalid' fixture "$remote" "$host"
docker run --rm --network bridge --cap-drop ALL --cap-add NET_ADMIN \
    --mount "type=bind,src=$dir/client,dst=/fixture/client,readonly" \
    -e FUGUE_TEST_DISPOSABLE_K3S_METRICS=1 -e "FUGUE_TEST_METRICS_IP=$host" \
    --entrypoint /bin/sh "$image" -ec '
        FUGUE_TEST_METRICS_STAGE=before /fixture/client/probe -test.run "^TestRealEtcdScrapeWithoutAPIAccess$" -test.v
        iptables -I OUTPUT -p tcp --dport 6443 -j REJECT
        FUGUE_TEST_METRICS_STAGE=partition /fixture/client/probe -test.run "^TestRealEtcdScrapeWithoutAPIAccess$" -test.v -test.timeout=90s'
