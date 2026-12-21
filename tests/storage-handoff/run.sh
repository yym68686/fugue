#!/usr/bin/env bash
set -euo pipefail
test "$PWD" = /work && test "$(stat -f -c %T .)" = tmpfs
ulimit -c 0
python3 /lab/bundle.py
if [[ $1 == extents ]]; then
    # Only guest metadata and markers occupy host blocks.
    truncate -s 112G account.raw
else
    truncate -s 384M account.raw
fi
if [[ $1 == handover ]]; then
    truncate -s 112M target.raw
    truncate -s 96M vault.raw
fi
exec python3 -u /lab/test.py "$@"
