#!/usr/bin/env bash
set -euo pipefail
base="$BASE_SHA"
if [[ ! "$base" =~ ^[0-9a-f]{40}$ || "$base" == 0000000000000000000000000000000000000000 ]]; then base="$(git rev-parse HEAD^)"; fi
if git diff --quiet "$base" HEAD -- scripts/ci_postgres.sh Dockerfile.backup-execution-worker cmd/fugue-backup-execution-worker deploy/releases/backup-execution-worker internal/appmanageddb internal/backuprestore internal/backupworker internal/storagemaintenance internal/schemamigrate/{backup_execution_worker,backup_execution_cleanup_worker,backup_maintenance_worker}.sql internal/store/{backup_execution_worker,backup_execution_source,backup_execution_access_test,storage_maintenance_owner,storage_maintenance_owner_test}.go internal/store/{backupexecutionpg,contract/backup.go} internal/store/internal/{appstatuspg/deletion.go,backupfence,backuppg,workspacetransfer/snapshots.go} scripts/{provision_backup_execution,provision_backup_execution_source,test_provision_backup_maintenance,test_backup_export_source,apply_backup_execution_handoff,apply_backup_maintenance_handoff,test_apply_backup_execution_handoff,verify_backup_execution_rollout,test_verify_backup_execution_rollout}.py; then exit 0; fi
source scripts/ci_postgres.sh
start_ci_postgres
export BACKUP_FIXTURE_ADMIN_URL="$CI_POSTGRES/postgres?sslmode=disable"
export FUGUE_STORE_TEST_POSTGRES="$CI_POSTGRES/fugue_test_backup_execution?sslmode=disable"
export FUGUE_BACKUP_EXECUTION_HANDOFF_TEST_DSN="$CI_POSTGRES/fugue_test_backup_execution_handoff?sslmode=disable"
export FUGUE_BACKUP_MAINTENANCE_TEST_DSN="$CI_POSTGRES/fugue_test_backup_maintenance?sslmode=disable"
psql "$BACKUP_FIXTURE_ADMIN_URL" -Xq -v ON_ERROR_STOP=1 -c 'CREATE DATABASE fugue_test_backup_execution'
psql "$BACKUP_FIXTURE_ADMIN_URL" -Xq -v ON_ERROR_STOP=1 -c 'CREATE DATABASE fugue_test_backup_execution_handoff'
psql "$BACKUP_FIXTURE_ADMIN_URL" -Xq -v ON_ERROR_STOP=1 -c 'CREATE DATABASE fugue_test_backup_maintenance'
FUGUE_DATABASE_URL="$FUGUE_STORE_TEST_POSTGRES" go run ./cmd/fugue-store-setup
psql "$FUGUE_STORE_TEST_POSTGRES" -Xq -v ON_ERROR_STOP=1 -f internal/schemamigrate/compiler_input_zero_temp.sql
go test -count=1 ./internal/store -run '^TestPostgres(BackupExecutionCredentialRequiresLiveWorkerClaim|StorageMaintenanceOwnerPreservesIntents|APIStorageMaintenanceCannotWriteAfterLockSessionDies)$' -v
go test -count=1 ./internal/appmanageddb ./internal/backupworker ./internal/storagemaintenance ./internal/store/backupexecutionpg ./internal/store/internal/{backupfence,backuppg,workspacetransfer} ./cmd/fugue-backup-execution-worker
FUGUE_DATABASE_URL="$FUGUE_BACKUP_MAINTENANCE_TEST_DSN" go run ./cmd/fugue-store-setup
python3 -B -m unittest scripts.test_apply_backup_execution_handoff scripts.test_verify_backup_execution_rollout scripts.test_provision_backup_maintenance scripts.test_backup_export_source
echo 'verified=true' >> "$GITHUB_OUTPUT"
