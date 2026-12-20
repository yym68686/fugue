#!/usr/bin/env bash
# An isolated single-directory crash image exercises PostgreSQL WAL recovery.
# It does not emulate an online CSI snapshot, a repository, or a CNPG operator.
set -euo pipefail
image=$(docker image inspect --format '{{.Id}}' postgres:17)
archive=$(docker volume create)
trap 'docker volume rm "$archive" >/dev/null' EXIT
mount=/var/lib/postgresql/data
lab=(docker run --pull=never -i --rm --network none --user postgres --entrypoint bash)
"${lab[@]}" -v "$archive:$mount" "$image" -seu <<'SOURCE'
set -o pipefail
export PGHOST=/tmp PGDATABASE=postgres PGDATA=/tmp/source
postgres --version
initdb -D "$PGDATA" -A trust --no-locale -E UTF8 --data-checksums >/dev/null
pg_ctl -D "$PGDATA" -o "-k /tmp -c listen_addresses='' -c checkpoint_timeout=30min" -l /tmp/source.log start
sql() { psql -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
sql "CREATE TABLE marks(id text primary key); CHECKPOINT;"
sql "SELECT system_identifier FROM pg_control_system()" > /var/lib/postgresql/data/identifier
# Keep an uncommitted change in progress across the crash boundary.
coproc CLIENT { psql -XAtq -v ON_ERROR_STOP=1; }
echo "BEGIN; INSERT INTO marks VALUES ('not-committed'); SELECT 'pending';" >&"${CLIENT[1]}"
read -r state <&"${CLIENT[0]}"
test "$state" = pending
sql "INSERT INTO marks VALUES ('before-point');"
sql "INSERT INTO marks SELECT 'row-'||n FROM generate_series(1,20000) n;"
test "$(sql 'SELECT count(*) FROM marks')" = 20001
pg_ctl -D "$PGDATA" stop -m immediate
tar -C "$PGDATA" -cf /var/lib/postgresql/data/point.tar .
(cd /var/lib/postgresql/data && sha256sum point.tar > point.sha)
pg_ctl -D "$PGDATA" -o "-k /tmp -c listen_addresses=''" -l /tmp/source.log start
sql "INSERT INTO marks VALUES ('after-point');"
test "$(sql 'SELECT count(*) FROM marks')" = 20002
pg_ctl -D "$PGDATA" stop -m fast
echo 'Source recorded a later change, source container will now be removed.'
SOURCE
"${lab[@]}" -v "$archive:$mount:ro" "$image" -seu <<'RESTORE'
set -o pipefail
export PGHOST=/tmp PGDATABASE=postgres PGDATA=/tmp/isolated
test ! -e /tmp/source
mkdir -m 0700 "$PGDATA"
cd /var/lib/postgresql/data
sha256sum -c point.sha
tar -C "$PGDATA" -xf point.tar
test "$(cat "$PGDATA/PG_VERSION")" = 17
pg_ctl -D "$PGDATA" -o "-k /tmp -c listen_addresses=''" -l /tmp/recovery.log start
sql() { psql -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
test "$(cat identifier)" = "$(sql 'SELECT system_identifier FROM pg_control_system()')"
grep -q 'redo starts at' /tmp/recovery.log
grep -q 'redo done at' /tmp/recovery.log
test "$(sql "SELECT count(*) FROM marks WHERE id IN ('after-point','not-committed')")" = 0
test "$(sql "SELECT count(*) FROM marks WHERE id='before-point'")" = 1
test "$(sql 'SELECT count(*) FROM marks')" = 20001
test "$(sql 'SELECT pg_is_in_recovery()')" = f
pg_ctl -D "$PGDATA" stop -m fast
pg_checksums --check -D "$PGDATA"
echo 'PASS same system identifier, WAL replay complete, 20001 committed rows, no later or uncommitted marker'
RESTORE
