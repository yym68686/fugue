#!/bin/sh
# Build the isolated qualification proxy on Alpine Linux. No network access.
set -eu
if [ "$#" -ne 2 ] || [ ! -f "$1" ] || [ -e "$2" ] || [ -L "$2" ]; then
    echo "usage: $0 haproxy-3.2.28.tar.gz NEW_OUTPUT_PATH" >&2
    exit 2
fi
digest=56d08f65cfa756e95e8b64b76e28bdd5163c52d8a633dfa6a553f641e575698e
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
cp "$1" "$dir/source.tgz"
printf '%s  %s\n' "$digest" "$dir/source.tgz" | sha256sum -c -
tar -C "$dir" -xzf "$dir/source.tgz"
src="$dir/haproxy-3.2.28"
cp "$(dirname "$0")/fugue_body.c" "$src/src/"
make -C "$src" -j"${JOBS:-4}" TARGET=linux-glibc USE_LIBCRYPT= USE_GETADDRINFO=1 \
    USE_OPENSSL=1 USE_LUA=1 LUA_LIB=/usr/lib/lua5.4 LUA_INC=/usr/include/lua5.4 \
    LUA_LIB_NAME=lua USE_PCRE2=1 USE_TFO=1 EXTRA_OBJS=src/fugue_body.o haproxy
strip "$src/haproxy"
"$src/haproxy" -vv | grep -F fugue-body
install -m 755 "$src/haproxy" "$2"
