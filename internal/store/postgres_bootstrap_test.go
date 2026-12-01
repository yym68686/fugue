package store

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"fugue/internal/testpostgres"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestStoreStartupRequiresPostgres(t *testing.T) {
	state := New("  ")
	startup := []struct {
		name string
		run  func() error
	}{
		{"initialize", state.Init},
		{"bootstrap schema", state.BootstrapSchema},
		{"check readiness", func() error { return state.CheckReadiness(context.Background()) }},
	}
	for _, entry := range startup {
		t.Run(entry.name, func(t *testing.T) {
			if err := entry.run(); err == nil || !strings.Contains(err.Error(), "FUGUE_DATABASE_URL is required") {
				t.Fatalf("startup without a PostgreSQL DSN returned %v", err)
			}
		})
	}
}

func TestApplyPostgresSchemaTxSkipsDDLWhenFingerprintMatches(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("create sqlmock db: %v", err)
	}
	defer db.Close()

	s := &Store{databaseURL: "postgres://example", db: db, dbReady: true}

	mock.ExpectBegin()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}

	mock.ExpectExec(regexp.QuoteMeta(postgresMetaSchemaStatement)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT value FROM fugue_meta WHERE key = $1`)).
		WithArgs(postgresSchemaFingerprintMetaKey).
		WillReturnRows(sqlmock.NewRows([]string{"value"}).AddRow(postgresSchemaFingerprint()))

	applied, err := s.applyPostgresSchemaTx(context.Background(), tx)
	if err != nil {
		t.Fatalf("applyPostgresSchemaTx: %v", err)
	}
	if applied {
		t.Fatal("expected schema bootstrap to skip DDL when fingerprint matches")
	}

	mock.ExpectRollback()
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback tx: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sqlmock expectations: %v", err)
	}
}

func TestSchemaBatchFailureDoesNotAdvanceFingerprint(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	mock.ExpectExec(regexp.QuoteMeta(postgresMetaSchemaStatement)).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT value FROM fugue_meta WHERE key = $1`)).
		WithArgs(postgresSchemaFingerprintMetaKey).
		WillReturnRows(sqlmock.NewRows([]string{"value"}).AddRow("previous-schema"))
	mock.ExpectExec(regexp.QuoteMeta(`SELECT set_config('lock_timeout', $1, true)`)).
		WithArgs(formatPostgresDuration(postgresBootstrapLockTimeout)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(postgresSchemaBatch())).WillReturnError(fmt.Errorf("synthetic DDL failure"))
	if applied, err := (&Store{}).applyPostgresSchemaTx(context.Background(), tx); err == nil || applied {
		t.Fatalf("failed schema batch was accepted: applied=%t err=%v", applied, err)
	}
	mock.ExpectRollback()
	_ = tx.Rollback()
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestApplyPostgresSchemaTxAppliesDDLAndStoresFingerprintWhenMissing(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("create sqlmock db: %v", err)
	}
	defer db.Close()

	s := &Store{databaseURL: "postgres://example", db: db, dbReady: true}

	mock.ExpectBegin()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}

	mock.ExpectExec(regexp.QuoteMeta(postgresMetaSchemaStatement)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT value FROM fugue_meta WHERE key = $1`)).
		WithArgs(postgresSchemaFingerprintMetaKey).
		WillReturnRows(sqlmock.NewRows([]string{"value"}))
	mock.ExpectExec(regexp.QuoteMeta(`SELECT set_config('lock_timeout', $1, true)`)).
		WithArgs(formatPostgresDuration(postgresBootstrapLockTimeout)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(postgresSchemaBatch())).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`
INSERT INTO fugue_meta (key, value, updated_at)
VALUES ($1, $2, NOW())
ON CONFLICT (key) DO UPDATE
SET value = EXCLUDED.value, updated_at = NOW()
`)).
		WithArgs(postgresSchemaFingerprintMetaKey, postgresSchemaFingerprint()).
		WillReturnResult(sqlmock.NewResult(0, 1))

	applied, err := s.applyPostgresSchemaTx(context.Background(), tx)
	if err != nil {
		t.Fatalf("applyPostgresSchemaTx: %v", err)
	}
	if !applied {
		t.Fatal("expected schema bootstrap to apply DDL when fingerprint is missing")
	}

	mock.ExpectRollback()
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback tx: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("sqlmock expectations: %v", err)
	}
}

func TestPostgresSchemaIncludesOperationLookupIndexes(t *testing.T) {
	t.Parallel()

	schema := strings.Join(postgresSchemaStatements, "\n")
	for _, indexName := range []string{
		"idx_fugue_operations_app_created_at",
		"idx_fugue_operations_app_status",
		"idx_fugue_operations_tenant_created_at",
		"idx_fugue_operations_tenant_app_status",
		"idx_fugue_operations_oom_right_sizing_event",
	} {
		if !strings.Contains(schema, indexName) {
			t.Fatalf("postgres schema is missing %s", indexName)
		}
	}
}

func TestPostgresSchemaDoesNotRecreateRetiredEdgeDNSCompatibilityStore(t *testing.T) {
	t.Parallel()

	schema := strings.Join(postgresSchemaStatements, "\n")
	if strings.Contains(schema, "fugue_edge_dns_bundle_artifacts") {
		t.Fatal("PostgreSQL bootstrap must not recreate the retired mutable Edge DNS artifact store")
	}
}

func TestPostgresSchemaIncludesBoundedAppPaginationIndexes(t *testing.T) {
	t.Parallel()

	schema := strings.Join(postgresSchemaStatements, "\n")
	for _, indexName := range []string{
		"idx_fugue_apps_created_id_desc",
		"idx_fugue_apps_updated_id_desc",
		"idx_fugue_apps_name_id_ci",
		"idx_fugue_apps_tenant_project_created_id_desc",
		"idx_fugue_apps_phase_created_id_desc",
		"idx_fugue_app_domains_verified_app_hostname_ci",
	} {
		if !strings.Contains(schema, indexName) {
			t.Fatalf("postgres schema is missing pagination index %s", indexName)
		}
	}
}

func TestPostgresSchemaIncludesExpectedConsumerSetPersistence(t *testing.T) {
	t.Parallel()

	schema := strings.Join(postgresSchemaStatements, "\n")
	for _, required := range []string{
		"CREATE TABLE IF NOT EXISTS fugue_platform_expected_consumer_sets",
		"idx_fugue_platform_expected_consumers_release_revision",
		"idx_fugue_platform_expected_consumers_artifact_release",
		"idx_fugue_platform_expected_consumers_kind_scope",
	} {
		if !strings.Contains(schema, required) {
			t.Fatalf("postgres schema is missing %s", required)
		}
	}
}

func TestPostgresSchemaIncludesPlatformConsumerHeartbeatEnvelope(t *testing.T) {
	t.Parallel()

	schema := strings.Join(postgresSchemaStatements, "\n")
	for _, required := range []string{
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS credential_id",
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS release_set_id",
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS expected_consumer_set_id",
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS fencing_token",
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS protocol_version",
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS schema_version",
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS sequence",
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS issued_at",
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS nonce",
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS generation_sequence",
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS evidence_hash",
		"ALTER TABLE fugue_platform_consumer_instances ADD COLUMN IF NOT EXISTS identity_verified",
		"idx_fugue_platform_consumers_release_set",
	} {
		if !strings.Contains(schema, required) {
			t.Fatalf("postgres schema is missing %s", required)
		}
	}
}

func TestPostgresSchemaIncludesPlatformLKGHistoryRetention(t *testing.T) {
	t.Parallel()

	schema := strings.Join(postgresSchemaStatements, "\n")
	for _, required := range []string{
		"CREATE TABLE IF NOT EXISTS fugue_platform_lkg_snapshot_history",
		"DROP CONSTRAINT IF EXISTS fugue_platform_lkg_snapshot_h_artifact_kind_scope_key_gener_key",
		"idx_fugue_platform_lkg_history_kind_scope_sequence",
		"idx_fugue_platform_lkg_history_kind_scope_verified",
		"FROM fugue_platform_lkg_snapshots",
		"ON CONFLICT (id) DO NOTHING",
	} {
		if !strings.Contains(schema, required) {
			t.Fatalf("postgres schema is missing %s", required)
		}
	}
	if strings.Contains(schema, "UNIQUE (artifact_kind, scope_key, generation)") {
		t.Fatal("PostgreSQL LKG history must allow a rollback generation to be re-verified as a new immutable event")
	}
}

func TestPostgresSchemaAppliesToLiveTestDatabase(t *testing.T) {
	s := New(testpostgres.Database(t, "store-startup"))
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := s.Init(); err != nil {
		t.Fatalf("init store against live test database: %v", err)
	}
}
