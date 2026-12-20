#!/bin/sh
# Build the host and qualification proxy on Alpine Linux. No network access.
set -eu
if [ "$#" -ne 2 ] || [ ! -f "$1" ] || [ -e "$2" ] || [ -L "$2" ]; then
    echo "usage: $0 haproxy-3.2.29.tar.gz NEW_OUTPUT_PATH" >&2
    exit 2
fi
digest=3454c5c0149796ff08d32e7a74c29ad21a23ad67d2ba640ca6f3a31d323460b1
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
cp "$1" "$dir/source.tgz"
printf '%s  %s\n' "$digest" "$dir/source.tgz" | sha256sum -c -
tar -C "$dir" -xzf "$dir/source.tgz"
src="$dir/haproxy-3.2.29"
# Scope the changes to the pinned upstream sources and verify each result.
(cd "$src" && patch -p1) < "$(dirname "$0")/soft-stop.patch"
printf '%s  %s\n' "d6f44e255fafec64d4c31fcd4a24d673994e57272c0c61ec4b13235cb00f8e3b" "$src/src/haproxy.c" | sha256sum -c -
(cd "$src" && patch -p1) < "$(dirname "$0")/quic-reassembly.patch"
printf '%s  %s\n' "5c302d2c1f9bb2ca365613b5bba36ca39d587f2cc37626da139f4532f746f8e3" "$src/include/haproxy/ncbuf-t.h" \
    "5167473fbd9fef32c1a09a370a713d113c0a625f95107dd0f7aeeb00810fdeaf" "$src/src/ncbuf.c" | sha256sum -c -
cc -O2 -Wall -I"$src/include" "$src/src/ncbuf.c" "$(dirname "$0")/quic-reassembly-test.c" -o "$dir/check-reassembly"
"$dir/check-reassembly"
(cd "$src" && patch -p1) < "$(dirname "$0")/quic-stream-credit.patch"
printf '%s  %s\n' "b8185ef7972fc428f1284b61e7408c3d4e3bc29c71c98ad0265096cd9a62db44" "$src/src/mux_quic.c" | sha256sum -c -
cp "$(dirname "$0")/fugue_body.c" "$src/src/"
# This is a standalone PIE. The musl startup relocator cannot initialize
# a dynamic thread offset for the main executable on every architecture.
# Resolve thread-local data at link time and keep ASLR enabled.
make -C "$src" -j"${JOBS:-4}" TARGET=linux-musl CFLAGS=-ftls-model=local-exec \
    LDFLAGS=-static-pie EXPORT_SYMBOL=--no-export-dynamic USE_LIBCRYPT= USE_GETADDRINFO=1 \
    USE_OPENSSL=1 USE_QUIC=1 USE_LUA=1 LUA_LIB=/usr/lib/lua5.4 LUA_INC=/usr/include/lua5.4 \
    LUA_LIB_NAME=lua USE_PCRE2=1 USE_TFO=1 EXTRA_OBJS=src/fugue_body.o haproxy
strip "$src/haproxy"
readelf -h "$src/haproxy" | grep -Eq 'Type:[[:space:]]+DYN'
if readelf -l "$src/haproxy" | grep -q INTERP ||
   readelf -rW "$src/haproxy" | grep -Eq '(TPOFF|TPREL|TLSDESC|DTPMOD)'; then
    echo "host binary requires a runtime loader or thread-local relocation" >&2
    exit 1
fi
# Check the process exit status as well as the feature list. A pipeline
# ending in grep would silently accept a crash during deinitialization.
"$src/haproxy" -vv >"$dir/version"
grep -F fugue-body "$dir/version"
install -m 755 "$src/haproxy" "$2"
