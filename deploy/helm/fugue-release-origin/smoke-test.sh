#!/usr/bin/env bash
set -euo pipefail

chart="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
fixture="$(mktemp -d)"
reader="fugue-origin-reader-$$"
intake="fugue-origin-intake-$$"
volume="fugue-origin-data-$$"
cleanup() {
  docker rm -f "$intake" "$reader" >/dev/null 2>&1 || true
  docker volume rm "$volume" >/dev/null 2>&1 || true
  rm -r -- "$fixture"
}
trap cleanup EXIT

chmod 755 "$fixture"
helm lint --strict "$chart" --set existingClaim=fixture,tlsSecret=fixture
helm template release-origin "$chart" --set existingClaim=fixture,tlsSecret=fixture,clusterIP=10.43.0.42 > "$fixture/rendered.yaml"
image="$(ruby -ryaml -e '
  records = YAML.load_stream(File.read(ARGV.fetch(0)))
  deployment = records.find { |r| r && r["kind"] == "Deployment" }
  spec = deployment.fetch("spec")
  pod = spec.dig("template", "spec")
  abort "expected one origin pod and no service account token" unless spec["replicas"] == 1 &&
    spec.dig("strategy", "type") == "Recreate" && pod["automountServiceAccountToken"] == false
  containers = pod.fetch("containers")
  abort "reader and intake must use the same image" unless containers.map { |c| c.fetch("image") }.uniq.size == 1
  config = records.find { |r| r && r["kind"] == "ConfigMap" }.fetch("data")
  reader, intake = containers.map { |c| c.fetch("volumeMounts").find { |m| m["name"] == "artifacts" } }
  abort "artifact volume must be read-only for the reader" unless reader["readOnly"] == true && intake["readOnly"] == false
  service = records.find { |r| r && r["kind"] == "Service" }.fetch("spec")
  abort "Service must preserve its independently reserved IP" unless service["clusterIP"] == "10.43.0.42"
  abort "Service must expose only the HTTPS reader" unless service.fetch("ports").map { |p| p.fetch("targetPort") } == ["https"]
  abort "intake must bind only to loopback" unless YAML.safe_load(config.fetch("intake.yml")).dig("http", "addr") == "127.0.0.1:5001"
  config.each { |name, contents| File.write(File.join(ARGV.fetch(1), name), contents) }
  puts containers.first.fetch("image")
' "$fixture/rendered.yaml" "$fixture")"
docker volume create "$volume" >/dev/null
# Kubernetes sets the PVC group through fsGroup.
docker run --rm --entrypoint chgrp -v "$volume:/var/lib/registry" "$image" 10000 /var/lib/registry
docker run --rm --entrypoint chmod -v "$volume:/var/lib/registry" "$image" 2775 /var/lib/registry
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -sha256 -subj /CN=localhost \
  -addext subjectAltName=DNS:localhost -keyout "$fixture/tls.key" -out "$fixture/tls.crt" >/dev/null 2>&1
chmod 644 "$fixture/tls.key"

run_reader() {
  docker run -d --name "$reader" --read-only --user 10000:10000 --cap-drop ALL \
    --security-opt no-new-privileges -p 127.0.0.1::5000 \
    -v "$fixture/reader.yml:/etc/release-origin/reader.yml:ro" \
    -v "$fixture/tls.key:/etc/registry-tls/tls.key:ro" \
    -v "$fixture/tls.crt:/etc/registry-tls/tls.crt:ro" \
    -v "$volume:/var/lib/registry:ro" \
    --entrypoint registry "$image" serve /etc/release-origin/reader.yml >/dev/null
  origin="https://localhost:$(docker port "$reader" 5000/tcp | cut -d: -f2)"
  curl --silent --show-error --fail --retry 8 --retry-connrefused --retry-delay 1 \
    --cacert "$fixture/tls.crt" "$origin/v2/" >/dev/null
}

run_reader
docker run -d --name "$intake" --network "container:$reader" --read-only --user 10000:10000 \
  --cap-drop ALL --security-opt no-new-privileges \
  -v "$fixture/intake.yml:/etc/release-origin/intake.yml:ro" \
  -v "$volume:/var/lib/registry" \
  --entrypoint registry "$image" serve /etc/release-origin/intake.yml >/dev/null

intake_curl() {
  docker run --rm --network "container:$reader" -v "$fixture:/fixture:ro" \
    docker.io/curlimages/curl@sha256:935d9100e9ba842cdb060de42472c7ca90cfe9a7c96e4dacb55e79e560b3ff40 \
    --silent --show-error "$@"
}

sha256() {
  openssl dgst -sha256 "$1" | awk '{print "sha256:" $NF}'
}

repo=release/smoke
api="http://127.0.0.1:5001/v2/$repo"
intake_curl --fail --retry 8 --retry-connrefused --retry-delay 1 http://127.0.0.1:5001/v2/ >/dev/null
printf 'release origin fixture\n' > "$fixture/content"
tar -czf "$fixture/layer.tar.gz" -C "$fixture" content
layer_digest="$(sha256 "$fixture/layer.tar.gz")"
gzip -dc "$fixture/layer.tar.gz" > "$fixture/layer.tar"
diff_id="$(sha256 "$fixture/layer.tar")"
jq -cn --arg id "$diff_id" '{architecture:"amd64",os:"linux",rootfs:{type:"layers",diff_ids:[$id]}}' > "$fixture/config.json"
config_digest="$(sha256 "$fixture/config.json")"
config_type=application/vnd.oci.image.config.v1+json
manifest_type=application/vnd.oci.image.manifest.v1+json
jq -cn --arg cd "$config_digest" --arg ld "$layer_digest" --arg ct "$config_type" --arg mt "$manifest_type" \
  --argjson cs "$(wc -c < "$fixture/config.json")" --argjson ls "$(wc -c < "$fixture/layer.tar.gz")" \
  '{schemaVersion:2,mediaType:$mt,config:{mediaType:$ct,digest:$cd,size:$cs},layers:[{mediaType:"application/vnd.oci.image.layer.v1.tar+gzip",digest:$ld,size:$ls}]}' \
  > "$fixture/manifest.json"
manifest_digest="$(sha256 "$fixture/manifest.json")"
pin="fugue-recovery-sha256-${manifest_digest#sha256:}"

upload_blob() {
  local path="$1" digest="$2" location
  location="$(intake_curl --fail -X POST -o /dev/null -w '%header{location}' "$api/blobs/uploads/")"
  [[ "$location" == "$api/blobs/uploads/"* ]]
  intake_curl --fail -X PUT -H 'Content-Type: application/octet-stream' \
    --data-binary "@/fixture/$path" "$location&digest=$digest" >/dev/null
}

upload_blob config.json "$config_digest"
upload_blob layer.tar.gz "$layer_digest"
intake_curl --fail -X PUT -H "Content-Type: $manifest_type" \
  --data-binary @/fixture/manifest.json "$api/manifests/$pin" >/dev/null

reader_curl() {
  curl --silent --show-error --cacert "$fixture/tls.crt" "$@"
}

verify_readback() {
  for reference in "$pin" "$manifest_digest"; do
    reader_curl --fail -H "Accept: $manifest_type" "$origin/v2/$repo/manifests/$reference" > "$fixture/download"
    [[ "$(sha256 "$fixture/download")" == "$manifest_digest" ]]
  done
  for blob in "$config_digest" "$layer_digest"; do
    reader_curl --fail "$origin/v2/$repo/blobs/$blob" > "$fixture/download"
    [[ "$(sha256 "$fixture/download")" == "$blob" ]]
  done
}

[[ "$(reader_curl -X POST -o /dev/null -w '%{http_code}' "$origin/v2/$repo/blobs/uploads/")" == 405 ]]
[[ "$(intake_curl -X DELETE -o /dev/null -w '%{http_code}' "$api/manifests/$manifest_digest")" == 405 ]]
verify_readback
docker rm -f "$intake" "$reader" >/dev/null
run_reader
verify_readback
printf 'Release origin retained the exact OCI manifest and blobs across restart.\n'
