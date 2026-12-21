#!/usr/bin/env bash
# Package the proxy that actually passed the Linux tests. The manifest and
# archive are inputs for a signed release, never an activation receipt.
set -euo pipefail
report=$1
proxy=$2
arch=$3
revision=$(git rev-parse HEAD)
[[ $(cat "$report/revision") == "$revision" ]]
if [[ -n "${GITHUB_SHA:-}" ]]; then [[ "$GITHUB_SHA" == "$revision" ]]; fi
case "$arch" in amd64|arm64) ;; *) exit 2 ;; esac
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/bin" "$work/units"
install -m 755 "$proxy" "$work/bin/haproxy"
for tool in fugue-edge fugue-dns fugue-edge-host; do
  GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "$work/bin/$tool" "./cmd/$tool"
done
install -m 644 deploy/edge-host/fugue-host-{edge,dns}.service "$work/units/"
python3 - "$work" "$report/checksums" "$revision" "$arch" <<'PY'
import sys,hashlib,json,pathlib
root=pathlib.Path(sys.argv[1])
parts={str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest()
       for p in sorted(root.rglob("*")) if p.is_file()}
passed={line.split()[1]:line.split()[0] for line in pathlib.Path(sys.argv[2]).read_text().splitlines()}
if passed["haproxy"]!=parts["bin/haproxy"]:
    raise SystemExit("proxy changed after qualification")
data={"schema":"fugue.edge-host-package/v1","revision":sys.argv[3],"arch":sys.argv[4],"files":parts}
(root/"manifest.json").write_text(json.dumps(data,sort_keys=True,separators=(",",":"))+"\n")
PY
# Verify the build directory before sealing it. Qualification also exercises
# the sealed archive with the Linux installer's strict extractor.
if [[ $(go env GOARCH) == "$arch" ]]; then
  go run ./cmd/fugue-edge-host verify-package "$work" "$revision" > "$report/verified-manifest.sha256"
else
  echo "host verifier architecture mismatch" >&2
  exit 1
fi
# macOS tar otherwise adds undeclared AppleDouble files.
COPYFILE_DISABLE=1 tar -czf "$report/edge-host-linux-$arch.tar.gz" -C "$work" manifest.json bin units
cp "$work/manifest.json" "$report/manifest.json"
(cd "$report" && sha256sum manifest.json "edge-host-linux-$arch.tar.gz") > "$report/package.sha256"
