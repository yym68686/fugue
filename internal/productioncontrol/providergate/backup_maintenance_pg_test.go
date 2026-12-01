package providergate

import (
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/testpostgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

func TestPostgresBackupMaintenanceFreeze(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := t.Context()
	const legacy = "fixture_backup_maintenance_legacy"
	const legacyPassword = "fixture-backup-maintenance-password"
	run := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	expectCode := func(err error, code string) {
		t.Helper()
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != code {
			t.Fatalf("expected SQLSTATE %s, got %v", code, err)
		}
	}
	// Use the same metadata keys and ownership function contracts as the real
	// installer. The existing store test executes the complete Worker queue.
	run(`CREATE TABLE IF NOT EXISTS public.fugue_meta (key text PRIMARY KEY,value text NOT NULL,updated_at timestamptz NOT NULL DEFAULT now());
		CREATE TABLE IF NOT EXISTS public.fugue_storage_maintenance_jobs (id text PRIMARY KEY);
		CREATE SCHEMA fugue_backup_execution;
		CREATE FUNCTION fugue_backup_execution.owner_v1() RETURNS text LANGUAGE sql STABLE AS $$ SELECT 'worker'::text $$;
		CREATE FUNCTION fugue_backup_execution.maintenance_owner_v1() RETURNS text LANGUAGE sql STABLE AS $$
		    SELECT COALESCE((SELECT value FROM public.fugue_meta WHERE key='backup-maintenance-writer/v1'),'api') $$;
		CREATE ROLE fixture_backup_maintenance_legacy LOGIN NOINHERIT PASSWORD '` + legacyPassword + `';
		GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON public.fugue_meta TO fixture_backup_maintenance_legacy;`)
	t.Cleanup(func() {
		if _, err := db.Exec(`DROP OWNED BY fixture_backup_maintenance_legacy; DROP ROLE fixture_backup_maintenance_legacy`); err != nil {
			t.Error(err)
		}
	})
	for range 2 {
		if err := ApplyBackupMaintenanceSchema(ctx, db); err != nil {
			t.Fatal(err)
		}
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	config.User = legacy
	config.Password = legacyPassword
	conn := stdlib.OpenDB(*config)
	defer conn.Close()
	var systemID, databaseID string
	if err := db.QueryRowContext(ctx, `SELECT system_identifier::text,current_database() FROM pg_control_system()`).Scan(&systemID, &databaseID); err != nil {
		t.Fatal(err)
	}
	shadow := "sha256:" + strings.Repeat("b", 64)
	freeze := func(database, shadow string, ownerAt *time.Time) (time.Time, error) {
		var at time.Time
		err := db.QueryRowContext(ctx, `SELECT fugue_backup_execution.freeze_maintenance_handoff_v1($1,$2,$3,$4,$5)`,
			"fixture", systemID, database, ownerAt, shadow).Scan(&at)
		return at, err
	}
	pre, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pre.Rollback()
	if _, err := pre.ExecContext(ctx, `INSERT INTO public.fugue_meta(key,value) VALUES ('backup-maintenance-writer/v1','worker')`); err != nil {
		t.Fatalf("install alone prevented legacy transfer: %v", err)
	}
	_, err = freeze(databaseID, shadow, nil)
	expectCode(err, "40001")
	if err := pre.Rollback(); err != nil {
		t.Fatal(err)
	}
	_, err = freeze("wrong_database", shadow, nil)
	expectCode(err, "40001")
	stale := time.Now().Add(-time.Minute)
	_, err = freeze(databaseID, shadow, &stale)
	expectCode(err, "40001")
	at, err := freeze(databaseID, shadow, nil)
	if err != nil || at.IsZero() {
		t.Fatalf("exact frozen predecessor was rejected: %v", err)
	}
	replay, err := freeze(databaseID, shadow, nil)
	if err != nil || !replay.Equal(at) {
		t.Fatalf("idempotent freeze changed the provider checkpoint: %v", err)
	}
	_, err = freeze(databaseID, "sha256:"+strings.Repeat("c", 64), nil)
	expectCode(err, "40001")
	if _, err := conn.ExecContext(ctx, `INSERT INTO public.fugue_meta(key,value) VALUES ('unrelated','ordinary')`); err != nil {
		t.Fatalf("freeze interfered with unrelated metadata: %v", err)
	}
	for _, query := range []string{
		`INSERT INTO public.fugue_meta(key,value) VALUES ('backup-maintenance-writer/v1','worker')`,
		`INSERT INTO public.fugue_meta(key,value) VALUES ('backup-maintenance-handoff/job/v1','retention')`,
		`UPDATE public.fugue_meta SET key='backup-maintenance-handoff/job/v1' WHERE key='unrelated'`,
		`TRUNCATE public.fugue_meta`,
	} {
		_, err := conn.ExecContext(ctx, query)
		expectCode(err, "42501")
	}
	_, err = db.ExecContext(ctx, `DELETE FROM fugue_backup_execution.native_maintenance_freeze_v1`)
	expectCode(err, "55000")
	var owner string
	if err := db.QueryRowContext(ctx, `SELECT fugue_backup_execution.maintenance_owner_v1()`).Scan(&owner); err != nil || owner != "api" {
		t.Fatalf("freeze changed maintenance ownership: %s, %v", owner, err)
	}
}
