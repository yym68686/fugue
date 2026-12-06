set -eu
initdb -D /fixture/pgdata -A trust --no-locale
pg_ctl -D /fixture/pgdata -l /fixture/postgres.log -o "-c listen_addresses='' -k /fixture" -w start
psql -h /fixture -d postgres -v ON_ERROR_STOP=1 -c 'CREATE TABLE fixture_rows (id int PRIMARY KEY, payload text); CHECKPOINT;'
psql -h /fixture -d postgres -v ON_ERROR_STOP=1 -c 'INSERT INTO fixture_rows SELECT i, md5(i::text) FROM generate_series(1,1000) AS i;'
pg_ctl -D /fixture/pgdata -m immediate -w stop
touch /fixture/prepared
exec sleep "${1:?bounded fixture lifetime required}"
