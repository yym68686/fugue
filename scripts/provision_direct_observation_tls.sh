#!/usr/bin/env bash
# Provision one immutable direct-observation credential generation. This never
# installs a listener, uses Kubernetes trust roots, or logs certificate keys.
set -euo pipefail
umask 077

namespace=${1:?namespace}
stem=${2:?credential generation name}
server=${3:?server DNS SAN}
client=${4:?client DNS SAN}
mode=${5:?--check or --apply}
label='^[a-z0-9]([a-z0-9-]*[a-z0-9])?$'
dns='^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$'
[[ $# == 5 && "$namespace" =~ $label && ${#namespace} -le 63 && "$stem" =~ $label && ${#stem} -le 48 &&
   "$server" =~ $dns && ${#server} -le 253 && "$client" =~ $dns && ${#client} -le 253 &&
   "$server" != "$client" && ( "$mode" == --check || "$mode" == --apply ) ]]

tmp=$(mktemp -d)
cleanup() {
  for name in relay.json scraper.json relay.data scraper.data \
    server-ca.key server-ca.crt client-ca.key client-ca.crt \
    server.key server.csr server.crt server.ext client.key client.csr client.crt client.ext; do
    if [[ -f "$tmp/$name" ]]; then rm -- "$tmp/$name"; fi
  done
  rmdir -- "$tmp"
}
trap cleanup EXIT
kube=(kubectl -n "$namespace" --request-timeout=12s)
relay_secret="$stem-relay"
scraper_secret="$stem-scraper"
"${kube[@]}" get secret "$relay_secret" --ignore-not-found -o json >"$tmp/relay.data"
"${kube[@]}" get secret "$scraper_secret" --ignore-not-found -o json >"$tmp/scraper.data"

verify_generation() {
  local role="$1" name="$2" authority="$3"
  jq -e --arg role "$role" --arg name "$name" --arg namespace "$namespace" --arg stem "$stem" --arg authority "$authority" '
    .kind == "Secret" and .type == "Opaque" and .immutable == true and
    .metadata.name == $name and .metadata.namespace == $namespace and
    .metadata.labels["fugue.pro/direct-observation-credentials"] == $stem and
    .metadata.labels["fugue.pro/direct-observation-credential-role"] == $role and
    ((.data|keys) == (["tls.crt","tls.key",$authority]|sort))' "$tmp/$role.data" >/dev/null
}
verify_material() {
  # Use separate trust roots and purposes. Do not emit certificate bodies.
  openssl verify -verify_hostname "$server" -purpose sslserver -CAfile "$tmp/server-ca.crt" "$tmp/server.crt" >/dev/null
  openssl verify -verify_hostname "$client" -purpose sslclient -CAfile "$tmp/client-ca.crt" "$tmp/client.crt" >/dev/null
  [[ "$(openssl x509 -noout -ext subjectAltName -in "$tmp/server.crt" | awk 'NR == 2 {$1=$1; print}')" == "DNS:$server" &&
     "$(openssl x509 -noout -ext subjectAltName -in "$tmp/client.crt" | awk 'NR == 2 {$1=$1; print}')" == "DNS:$client" ]]
  if openssl verify -purpose sslclient -CAfile "$tmp/server-ca.crt" "$tmp/server.crt" >/dev/null 2>&1 ||
     openssl verify -purpose sslserver -CAfile "$tmp/client-ca.crt" "$tmp/client.crt" >/dev/null 2>&1; then
    echo "Direct-observation leaves authorize more than their assigned role." >&2
    return 1
  fi
  for end in server client; do
    openssl x509 -noout -checkend 604800 -in "$tmp/$end.crt" >/dev/null
    [[ "$(openssl x509 -pubkey -noout -in "$tmp/$end.crt")" == "$(openssl pkey -pubout -in "$tmp/$end.key")" ]]
  done
  ! cmp -s "$tmp/server-ca.crt" "$tmp/client-ca.crt"
}
load_generation() {
  verify_generation relay "$relay_secret" client-ca.crt
  verify_generation scraper "$scraper_secret" server-ca.crt
  jq -er '.data["tls.crt"]|@base64d' "$tmp/relay.data" >"$tmp/server.crt"
  jq -er '.data["tls.key"]|@base64d' "$tmp/relay.data" >"$tmp/server.key"
  jq -er '.data["client-ca.crt"]|@base64d' "$tmp/relay.data" >"$tmp/client-ca.crt"
  jq -er '.data["tls.crt"]|@base64d' "$tmp/scraper.data" >"$tmp/client.crt"
  jq -er '.data["tls.key"]|@base64d' "$tmp/scraper.data" >"$tmp/client.key"
  jq -er '.data["server-ca.crt"]|@base64d' "$tmp/scraper.data" >"$tmp/server-ca.crt"
  verify_material
}
if [[ -s "$tmp/relay.data" || -s "$tmp/scraper.data" ]]; then
  if [[ ! -s "$tmp/relay.data" || ! -s "$tmp/scraper.data" ]]; then
    echo "An incomplete immutable direct-observation generation exists; use a new generation." >&2
    exit 1
  fi
  load_generation
  echo "Existing direct-observation credential generation verified."
  exit 0
fi

for end in server client; do
  purpose=serverAuth
  identity="$server"
  if [[ "$end" == client ]]; then purpose=clientAuth; identity="$client"; fi
  openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -sha256 -days 63 \
    -subj "/CN=Fugue direct observation $end $stem" -addext basicConstraints=critical,CA:TRUE,pathlen:0 \
    -addext keyUsage=critical,keyCertSign,cRLSign -out "$tmp/$end-ca.crt" -keyout "$tmp/$end-ca.key" 2>/dev/null
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -sha256 -subj "/CN=$end direct observation" \
    -out "$tmp/$end.csr" -keyout "$tmp/$end.key" 2>/dev/null
  printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=%s\nsubjectAltName=DNS:%s\n' \
    "$purpose" "$identity" >"$tmp/$end.ext"
  openssl x509 -req -sha256 -days 56 -CA "$tmp/$end-ca.crt" -CAkey "$tmp/$end-ca.key" \
    -set_serial "0x$(openssl rand -hex 16)" -extfile "$tmp/$end.ext" -in "$tmp/$end.csr" -out "$tmp/$end.crt" 2>/dev/null
done
verify_material

new_secret() {
  local role="$1" name="$2" self="$3" peer="$4"
  "${kube[@]}" create secret generic "$name" --dry-run=client -o json \
    --from-file="tls.crt=$tmp/$self.crt" --from-file="tls.key=$tmp/$self.key" --from-file="$peer-ca.crt=$tmp/$peer-ca.crt" |
    jq -c --arg stem "$stem" --arg role "$role" '.immutable=true |
      .metadata.labels["fugue.pro/direct-observation-credentials"]=$stem |
      .metadata.labels["fugue.pro/direct-observation-credential-role"]=$role' >"$tmp/$role.json"
  # Do not write a last-applied annotation (a second copy of the private key).
  "${kube[@]}" create --dry-run=server -f "$tmp/$role.json" -o name >/dev/null
}
new_secret relay "$relay_secret" server client
new_secret scraper "$scraper_secret" client server
if [[ "$mode" == --check ]]; then
  echo "The isolated Secret pair passes signing, verification and server dry-run."
  exit 0
fi
"${kube[@]}" create -f "$tmp/relay.json" -o name
"${kube[@]}" create -f "$tmp/scraper.json" -o name
"${kube[@]}" get secret "$relay_secret" -o json >"$tmp/relay.data"
"${kube[@]}" get secret "$scraper_secret" -o json >"$tmp/scraper.data"
load_generation
echo "Immutable direct-observation credential generation verified."
