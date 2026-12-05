#!/usr/bin/env bash
# This fixture has no production service account, no cluster and loopback only.
set -euo pipefail
base="${1:?base commit required}"
fixture_parent="${2:?temporary directory required}"
if ! [[ "$base" =~ ^[a-f0-9]{40}$ ]] || [[ "$base" == 0000000000000000000000000000000000000000 ]]; then
  base="$(git rev-parse HEAD^)"
fi
if git diff --quiet "$base" HEAD -- internal/controller/postgres_cold_direct.go internal/controller/postgres_cold_direct.py \
  internal/controller/postgres_cold_direct_test.go internal/controller/postgres_cold_migration.go \
  deploy/releases/controller deploy/environments/production/cnpg-controller/release.json scripts/rehearse_postgres_cold_direct.sh; then
  exit 0
fi
image="$(jq -er '.candidateReceipt.baked_postgres_verification.postgres_base | strings | select(test("@sha256:[a-f0-9]{64}$"))' deploy/environments/production/cnpg-controller/release.json)"
fixture="$(mktemp -d "$fixture_parent/cold-copy.XXXXXXXX")"
chmod 0755 "$fixture"
CGO_ENABLED=0 go test -c -o "$fixture/fixture.test" ./internal/controller
pg_path="$(docker run --rm --network none --read-only --entrypoint /bin/sh "$image" -ec '
  if ! command -v initdb >/dev/null; then
    set -- /usr/lib/postgresql/*/bin/initdb
    test "$#" = 1 && test -x "$1"
    PATH="${1%/initdb}:$PATH"
  fi
  printf "%s" "$PATH"
')"
docker run --rm --network none --read-only --tmpfs /tmp:mode=1777 --user 26:26 --entrypoint /fixture/fixture.test \
  -e FUGUE_COLD_REQUIRE_FIXTURE=1 -e "PATH=$pg_path" -v "$fixture:/fixture:ro" "$image" \
  -test.run '^TestColdDirect(TransportEndToEnd|CopiesStoppedPostgresWithActualSender)$' -test.v -test.timeout=4m
