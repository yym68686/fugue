#!/usr/bin/env bash
set -euo pipefail

bundle="$1"
root="$(mktemp -d)"
probe_pid=
cleanup() {
  if [[ -n "$probe_pid" ]]; then
    kill "$probe_pid" 2>/dev/null || true
    wait "$probe_pid" 2>/dev/null || true
  fi
  rm -r -- "$root"
}
trap cleanup EXIT
unit=fugue-capacity-recovery-observer
unit_dir=/etc/systemd/system
binary=/usr/local/libexec/fugue-capacity-recovery/fugue-production-control

# Verify the paired units in a disposable systemd root with the candidate at
# the exact installation path. Nothing is installed into the runner manager.
mkdir -p "$root/usr/lib/systemd/system" "$root$unit_dir" "$root/etc/fugue" "$root${binary%/*}"
for target in sysinit basic shutdown network-online timers; do
  install -m 0644 "/usr/lib/systemd/system/$target.target" "$root/usr/lib/systemd/system/$target.target"
done
install -m 0755 "$bundle/fugue-production-control" "$root$binary"
for suffix in service timer; do
  install -m 0644 "$bundle/$unit.$suffix" "$root$unit_dir/$unit.$suffix"
done
systemd-analyze verify --root="$root" --man=no --recursive-errors=no \
  "$unit_dir/$unit.service" "$unit_dir/$unit.timer"
systemd-analyze calendar --iterations=2 '*-*-* *:00/5:00 UTC'

# Run the candidate as an unprivileged user with the private token file
# against a disposable loopback TLS endpoint with no due probe round.
chmod 0755 "$root"
(
  umask 077
  printf '%s\n' 'smoke-test-observer' > "$root/token"
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -sha256 \
    -subj /CN=localhost -addext subjectAltName=DNS:localhost \
    -keyout "$root/fixture.key" -out "$root/fixture.crt" 2>/dev/null
)
chmod 0644 "$root/fixture.crt"
sudo -n chown nobody "$root/token"
sudo -n chmod 0400 "$root/token"

python3 - "$root" <<'PY' &
import pathlib
import ssl
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

root = pathlib.Path(sys.argv[1])

class Fixture(BaseHTTPRequestHandler):
    def do_GET(self):
        self.capacity_response()

    def do_POST(self):
        self.capacity_response()

    def capacity_response(self):
        if self.path != "/v1/admin/edge-recovery/client-probes":
            self.send_error(404)
            return
        if self.headers.get("Authorization") != "Bearer smoke-test-observer":
            self.send_error(403)
            return
        self.send_response(204)
        self.send_header("Cache-Control", "private, no-store")
        self.end_headers()

with HTTPServer(("127.0.0.1", 0), Fixture) as server:
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(root / "fixture.crt", root / "fixture.key")
    server.socket = tls.wrap_socket(server.socket, server_side=True)
    (root / "port").write_text(str(server.server_port), encoding="ascii")
    server.serve_forever()
PY
probe_pid=$!
for attempt in {1..50}; do
  [[ -s "$root/port" ]] && break
  kill -0 "$probe_pid"
  sleep 0.1
done
test -s "$root/port"
run_observer() {
  sudo -n systemd-run --wait --pipe --collect \
    --property=Type=oneshot \
    --property=User=nobody --property=NoNewPrivileges=yes --property=ProtectSystem=strict \
    --property=TimeoutStartSec=75s --setenv="SSL_CERT_FILE=$root/fixture.crt" \
    --setenv="FUGUE_CAPACITY_RECOVERY_API_ORIGIN=https://localhost:$(<"$root/port")" \
    "$root$binary" observe-capacity-recovery '${FUGUE_CAPACITY_RECOVERY_API_ORIGIN}' \
    "$root/token" "$1"
}
result="$(run_observer once)"
jq -e '. == {"status":"no_due_capacity_round"}' <<< "$result"
result="$(run_observer check-admitted)"
jq -e '. == {"check":"check-admitted","httpStatus":204}' <<< "$result"
