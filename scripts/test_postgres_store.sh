#!/usr/bin/env bash
set -euo pipefail

suites=(./internal/{api,store,controller,store/internal/apikeypg,store/internal/appmailpg,store/internal/apprelease,store/internal/appsshidentity,store/internal/appstatuspg,store/internal/artifactcontent,store/internal/edgecredentials,store/internal/edgenetwork,observationstorage/internal/edgequality,store/internal/localpvinventory,store/internal/imagecache,store/internal/machines,store/internal/runtimepg,cli,cli/datacontract,releaseflow,sshcontrol,qualityrollup,operationqueue,operationqueue/integration})
if [[ "${1:-}" == --list-suites ]]; then
  printf '%s\n' "${suites[@]}"
  exit 0
fi
if [[ "${1:-}" == --select-ci ]]; then
  exec python3 -B -m scripts.select_postgres_regressions "${2:?base commit required}" "${suites[@]}"
fi

: "${FUGUE_STORE_TEST_POSTGRES:?set to a disposable, empty, loopback PostgreSQL database}"
if [[ "${GITHUB_ACTIONS:-}" == true && -n "${BASE_SHA:-}" && -n "${RUNNER_TEMP:-}" ]]; then
  bash scripts/rehearse_postgres_cold_direct.sh "$BASE_SHA" "$RUNNER_TEMP"
fi
# Match the Go fixture's URL restrictions before executing any schema writes.
python3 - "$FUGUE_STORE_TEST_POSTGRES" <<'PY'
import sys
from urllib.parse import urlsplit

url = urlsplit(sys.argv[1])
if not (url.scheme in ('postgres', 'postgresql') and url.hostname in ('127.0.0.1', 'localhost')
        and url.path.startswith('/fugue_test') and url.query == 'sslmode=disable' and not url.fragment):
    sys.exit('test PostgreSQL URL must use loopback, a fugue_test database and sslmode=disable')
PY

if [[ "$(psql "$FUGUE_STORE_TEST_POSTGRES" -XAtqc "select count(*) from pg_class where relnamespace = 'public'::regnamespace and relkind in ('r','p')")" != 0 ]]; then
  echo 'refusing to initialize a populated PostgreSQL test template; create a fresh empty database' >&2
  exit 1
fi
FUGUE_DATABASE_URL="$FUGUE_STORE_TEST_POSTGRES" go run ./cmd/fugue-store-setup
psql "$FUGUE_STORE_TEST_POSTGRES" -Xq -v ON_ERROR_STOP=1 -f internal/schemamigrate/compiler_input_zero_temp.sql
(
  preview_dsn=$(python3 -B - "$FUGUE_STORE_TEST_POSTGRES" <<'PY'
import sys
from urllib.parse import urlsplit, urlunsplit

print(urlunsplit(urlsplit(sys.argv[1])._replace(path="/fugue_guardian_preview_test")))
PY
  )
  psql "$FUGUE_STORE_TEST_POSTGRES" -Xqw -v ON_ERROR_STOP=1 -c 'CREATE DATABASE fugue_guardian_preview_test'
  trap 'psql "$FUGUE_STORE_TEST_POSTGRES" -Xqw -v ON_ERROR_STOP=1 -c "DROP DATABASE fugue_guardian_preview_test WITH (FORCE)"' EXIT
  FUGUE_GUARDIAN_PREVIEW_TEST_DSN="$preview_dsn" python3 -B -m unittest scripts.test_provision_guardian_route_recovery_preview
)
export FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY=local-disposable-postgres-fixture-key
FUGUE_TEST_DATABASE_URL="$FUGUE_STORE_TEST_POSTGRES" \
  go test -count=1 -timeout 1m ./internal/{schemamigrate,store,workspaceworker,workspacetransferschema} \
    -run '^Test(AppTrafficShadow(MigrationPostgres|PostgresFencesStaleResults)|NodeWorkerPublicationWindowMigration|PassiveASNWorkerMigrationPreservesExistingWriterAndCheckpoint|WorkspaceMaintenanceQueueStandbyFencesClaimsAndRetries|TransferExpiry(PassRecoversAfterPostgreSQLSessionLoss|PostgreSQLAdapterFencesAndRetries)|WorkspaceUploadOriginInstallAndFence)$'
# Scope the ACL integration test to a separate blank database. CREATE is not
# idempotent: refuse a pre-existing fixture rather than test against its data.
(
  acl_dsn=$(python3 -B - "$FUGUE_STORE_TEST_POSTGRES" <<'PY'
import sys
from urllib.parse import urlsplit, urlunsplit

print(urlunsplit(urlsplit(sys.argv[1])._replace(path="/fugue_passive_acl_test")))
PY
  )
  psql "$FUGUE_STORE_TEST_POSTGRES" -Xqw -v ON_ERROR_STOP=1 -c 'CREATE DATABASE fugue_passive_acl_test'
  trap 'psql "$FUGUE_STORE_TEST_POSTGRES" -Xqw -v ON_ERROR_STOP=1 -c "DROP DATABASE fugue_passive_acl_test WITH (FORCE)"' EXIT
  FUGUE_PASSIVE_ACL_REHEARSAL_DSN="$acl_dsn" python3 -B -m unittest scripts.test_passive_asn_comparison_access
)
go test -count=1 -timeout 5m ./internal/automationshadow
if [[ "${FUGUE_AUTOMATION_PROVISION_TEST_DSN:-}" == "" ]]; then
  FUGUE_AUTOMATION_PROVISION_TEST_DSN=$(python3 -B - "$FUGUE_STORE_TEST_POSTGRES" <<'PY'
from urllib.parse import urlsplit, urlunsplit
import sys

url = urlsplit(sys.argv[1])
print(urlunsplit(url._replace(path="/fugue_test_automation_provision")))
PY
  )
  export FUGUE_AUTOMATION_PROVISION_TEST_DSN
  psql "$FUGUE_STORE_TEST_POSTGRES" -Xqw -v ON_ERROR_STOP=1 <<'SQL'
SELECT format('CREATE DATABASE fugue_test_automation_provision TEMPLATE %I', current_database()) \gexec
SQL
  trap 'psql "$FUGUE_STORE_TEST_POSTGRES" -Xqw -v ON_ERROR_STOP=1 -c "DROP DATABASE fugue_test_automation_provision WITH (FORCE)"' EXIT
fi
python3 -B -m unittest scripts.test_provision_automation_shadow_worker
go test -count=1 -timeout 2m ./internal/{observationstorage,passiveasnwriter} -run '^Test(HeartbeatRetentionPostgresResumesWithSignedBoundary|PassiveASNInputsPostgresReadScopeAndFreshness|PassiveASNWriterPostgresAtomicRestartAndFences)$'
if [[ "${GITHUB_ACTIONS:-}" == true && "${GITHUB_REF_TYPE:-}" == branch && -n "${AFFECTED_PG_SUITES:-}" ]]; then
  read -r -a suites <<<"$AFFECTED_PG_SUITES"
fi
go test -count=1 -timeout 35m -p 3 -parallel 4 "${suites[@]}" "$@"
