package store

import (
	"errors"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testpostgres"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestPostgresImportIndexBootstrapWithoutQueueOwnership(t *testing.T) {
	db, err := openPostgresDatabase(testpostgres.Database(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := t.Context()
	role := quotePostgresIntegrationIdentifier(t, model.NewID("import_request_fixture"))
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	exec := func(query string) {
		t.Helper()
		if _, err := tx.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}

	// The disposable PostgreSQL template is initialized from the repository's
	// schema, so exercise the missing-index case against its existing queue
	// table instead of creating a conflicting replacement.
	exec(`DROP INDEX IF EXISTS public.idx_fugue_app_database_import_jobs_status_created`)
	exec(appDatabaseImportIndexesSQL)
	exec(`CREATE ROLE ` + role + ` NOLOGIN`)
	exec(`GRANT SELECT, INSERT ON public.fugue_app_database_import_jobs TO ` + role)
	exec(`SET LOCAL ROLE ` + role)
	exec(appDatabaseImportIndexesSQL)

	var canEnqueue bool
	if err := tx.QueryRowContext(ctx, `SELECT has_table_privilege(current_user,
        'public.fugue_app_database_import_jobs', 'SELECT') AND has_table_privilege(current_user,
        'public.fugue_app_database_import_jobs', 'INSERT')`).Scan(&canEnqueue); err != nil || !canEnqueue {
		t.Fatalf("request identity cannot use the queue without owning its DDL: allowed=%t err=%v", canEnqueue, err)
	}
	exec(`SAVEPOINT request_ddl_probe`)
	var denied *pgconn.PgError
	if _, err := tx.ExecContext(ctx, appDatabaseImportStatusCreatedIndexDDL); !errors.As(err, &denied) || denied.Code != "42501" {
		t.Fatalf("legacy DDL did not require queue ownership: %v", err)
	}
	exec(`ROLLBACK TO SAVEPOINT request_ddl_probe; RESET ROLE;
DROP INDEX public.idx_fugue_app_database_import_jobs_status_created;
SAVEPOINT missing_import_index_probe; SET LOCAL ROLE ` + role)
	if _, err := tx.ExecContext(ctx, appDatabaseImportIndexesSQL); !errors.As(err, &denied) || denied.Code != "42501" {
		t.Fatalf("request identity could create a missing queue index: %v", err)
	}
	exec(`ROLLBACK TO SAVEPOINT missing_import_index_probe; RESET ROLE;
CREATE INDEX idx_fugue_app_database_import_jobs_status_created
    ON public.fugue_app_database_import_jobs (created_at, status)`)
	if _, err := tx.ExecContext(ctx, appDatabaseImportIndexesSQL); err == nil || !strings.Contains(err.Error(), "is not usable or has a different definition") {
		t.Fatalf("bootstrap accepted a different index definition: %v", err)
	}
}

func TestPostgresSchemaReplayWithSeparateImportQueueOwner(t *testing.T) {
	db, err := openPostgresDatabase(testpostgres.Database(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := t.Context()
	runtimeRole := quotePostgresIntegrationIdentifier(t, model.NewID("import_runtime"))
	ddlRole := quotePostgresIntegrationIdentifier(t, model.NewID("import_ddl"))
	schema := quotePostgresIntegrationIdentifier(t, model.NewID("import_schema"))
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	exec := func(query string) {
		t.Helper()
		if _, err := tx.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE ROLE ` + runtimeRole + ` NOLOGIN; CREATE ROLE ` + ddlRole + ` NOLOGIN; CREATE SCHEMA ` + schema + ` AUTHORIZATION ` + runtimeRole)
	exec(`SET LOCAL search_path = ` + schema + `; SET LOCAL ROLE ` + runtimeRole)
	s := &Store{}
	if applied, err := s.applyPostgresSchemaTx(ctx, tx); err != nil || !applied {
		t.Fatalf("initialize schema as runtime role: applied=%t err=%v", applied, err)
	}

	exec(`RESET ROLE;
ALTER TABLE fugue_app_database_import_jobs OWNER TO ` + ddlRole + `;
ALTER TABLE fugue_meta OWNER TO ` + ddlRole + `;
GRANT SELECT, INSERT ON fugue_app_database_import_jobs TO ` + runtimeRole + `;
GRANT SELECT, INSERT, UPDATE, DELETE ON fugue_meta TO ` + runtimeRole + `;
SET LOCAL ROLE ` + runtimeRole)
	if err := s.upsertMetaTx(ctx, tx, postgresSchemaFingerprintMetaKey, "prior-schema"); err != nil {
		t.Fatal(err)
	}
	if applied, err := s.applyPostgresSchemaTx(ctx, tx); err != nil || !applied {
		t.Fatalf("replay with separate queue owner: applied=%t err=%v", applied, err)
	}
	if applied, err := s.applyPostgresSchemaTx(ctx, tx); err != nil || applied {
		t.Fatalf("restart on matching fingerprint: applied=%t err=%v", applied, err)
	}
}
