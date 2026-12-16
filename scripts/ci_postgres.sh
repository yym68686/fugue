#!/usr/bin/env bash
# Source after the caller has selected a rehearsal. The subshells run by
# each Actions step own one loopback-only instance and its cleanup.
start_ci_postgres() {
  if ! command -v psql >/dev/null; then
    sudo apt-get update
    sudo apt-get install -y postgresql-client
  fi
  local address port attempt
  ci_postgres_id=$(docker run -d --rm --publish 127.0.0.1::5432 \
    --tmpfs /var/lib/postgresql/data:rw,size=3g \
    -e POSTGRES_PASSWORD=fugue-ci-fixture -e POSTGRES_DB=fugue_test \
    "${POSTGRES_IMAGE:?missing PostgreSQL fixture image}")
  trap 'docker rm -f "$ci_postgres_id" >/dev/null' EXIT
  address=$(docker port "$ci_postgres_id" 5432/tcp)
  [[ "$address" =~ ^127\.0\.0\.1:([0-9]+)$ ]] || return 1
  port=${BASH_REMATCH[1]}
  # Use the full URI scheme required by both import fence clients.
  CI_POSTGRES="postgresql://postgres:fugue-ci-fixture@127.0.0.1:$port"
  export FUGUE_STORE_TEST_POSTGRES="$CI_POSTGRES/fugue_test?sslmode=disable"
  for ((attempt = 0; attempt < 60; attempt++)); do
    if psql "$FUGUE_STORE_TEST_POSTGRES" -Xqw -v ON_ERROR_STOP=1 -c 'SELECT 1' >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "Disposable PostgreSQL did not accept a loopback query within 60s" >&2
  return 1
}
