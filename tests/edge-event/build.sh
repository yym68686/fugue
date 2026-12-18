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
cp "$(dirname "$0")/fugue_body.c" "$src/src/"
make -C "$src" -j"${JOBS:-4}" TARGET=linux-musl LDFLAGS=-static USE_LIBCRYPT= USE_GETADDRINFO=1 \
    USE_OPENSSL=1 USE_QUIC=1 USE_LUA=1 LUA_LIB=/usr/lib/lua5.4 LUA_INC=/usr/include/lua5.4 \
    LUA_LIB_NAME=lua USE_PCRE2=1 USE_TFO=1 EXTRA_OBJS=src/fugue_body.o haproxy
strip "$src/haproxy"
if readelf -l "$src/haproxy" | grep -q INTERP; then
    echo "expected a self-contained host binary" >&2
    exit 1
fi
"$src/haproxy" -vv | grep -F fugue-body
install -m 755 "$src/haproxy" "$2"
