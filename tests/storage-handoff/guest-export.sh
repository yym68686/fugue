#!/bin/sh
set -eu
test "$(id -u)" = 40001
test ! -r /pool/services/b/neighbor-b
test ! -r /pool/services/c/neighbor-c
test ! -w /stable
test -r /stable/marker
export HOME=/tmp
rest() { restic -o s3.bucket-lookup=path --no-cache "$@"; }
if test "$1" = first; then
    restic version
    rest init --repository-version 2
fi
rest backup --json --host volume-a --one-file-system /stable > /tmp/export
jq -Mcer 'select(.message_type=="summary")|{snapshot_id,data_blobs,data_added,data_added_packed,total_bytes_processed,total_files_processed}' /tmp/export
