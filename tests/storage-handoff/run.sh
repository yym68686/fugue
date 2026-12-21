#!/usr/bin/env bash
set -euo pipefail
test "$PWD" = /work && test "$(stat -f -c %T .)" = tmpfs
ulimit -c 0
python3 /lab/bundle.py
truncate -s 384M account.raw
truncate -s 112M target.raw
exec python3 -u /lab/test.py "$@"
