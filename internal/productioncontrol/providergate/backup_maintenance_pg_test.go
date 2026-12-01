package providergate

import (
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/productioncontrol"
	"fugue/internal/testpostgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

func TestPostgresBackupMaintenanceFreeze(t *testing.T) {
	for _, owner := range []string{"api", "worker"} {
		t.Run(owner, func(t *testing.T) {
			testPostgresBackupMaintenanceFreeze(t, owner)
		})
	}
}

func testPostgresBackupMaintenanceFreeze(t *testing.T, expectedOwner string) {
	dsn := testpostgres.Database(t, "")
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := t.Context()
	const legacy = "fixture_backup_maintenance_legacy"
	const reader = "fixture_backup_maintenance_reader"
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
	run(`REVOKE CREATE ON SCHEMA public FROM PUBLIC;
		CREATE TABLE IF NOT EXISTS public.fugue_meta (key text PRIMARY KEY,value text NOT NULL,updated_at timestamptz NOT NULL DEFAULT now());
		CREATE TABLE IF NOT EXISTS public.fugue_storage_maintenance_jobs (
		    id text PRIMARY KEY, kind text NOT NULL, scope_id text NOT NULL, status text NOT NULL,
		    updated_at timestamptz NOT NULL, body jsonb NOT NULL);
		CREATE SCHEMA fugue_backup_execution;
		INSERT INTO public.fugue_meta(key,value) VALUES ('backup-execution/owner/v1','worker');
		CREATE FUNCTION fugue_backup_execution.owner_v1() RETURNS text LANGUAGE sql STABLE AS $$
		    SELECT value FROM public.fugue_meta WHERE key='backup-execution/owner/v1' $$;
		CREATE FUNCTION fugue_backup_execution.maintenance_owner_v1() RETURNS text LANGUAGE sql STABLE AS $$
		    SELECT COALESCE((SELECT value FROM public.fugue_meta WHERE key='backup-maintenance-writer/v1'),'api') $$;
		REVOKE ALL ON FUNCTION fugue_backup_execution.owner_v1(), fugue_backup_execution.maintenance_owner_v1() FROM PUBLIC;
		CREATE VIEW fugue_backup_execution.worker_observation_v1 WITH (security_barrier=true) AS
		    SELECT 'worker'::text AS owner;
		CREATE ROLE fixture_backup_maintenance_legacy LOGIN NOINHERIT PASSWORD '` + legacyPassword + `';
		CREATE ROLE fixture_backup_maintenance_reader LOGIN NOINHERIT PASSWORD '` + legacyPassword + `';
		GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON public.fugue_meta TO fixture_backup_maintenance_legacy;`)
	t.Cleanup(func() {
		if _, err := db.Exec(`DROP OWNED BY fixture_backup_maintenance_legacy, fixture_backup_maintenance_reader;
			DROP ROLE fixture_backup_maintenance_legacy, fixture_backup_maintenance_reader`); err != nil {
			t.Error(err)
		}
	})
	for range 2 {
		if err := ApplyBackupMaintenanceSchema(ctx, db); err != nil {
			t.Fatal(err)
		}
	}
	run(`GRANT USAGE ON SCHEMA fugue_backup_execution TO fixture_backup_maintenance_reader;
		GRANT SELECT ON fugue_backup_execution.maintenance_freeze_observation_v1 TO fixture_backup_maintenance_reader;
		GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO fixture_backup_maintenance_reader`)
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	config.User = legacy
	config.Password = legacyPassword
	conn := stdlib.OpenDB(*config)
	defer conn.Close()
	config.User = reader
	observerDB := stdlib.OpenDB(*config)
	defer observerDB.Close()
	var systemID, databaseID string
	if err := db.QueryRowContext(ctx, `SELECT system_identifier::text,current_database() FROM pg_control_system()`).Scan(&systemID, &databaseID); err != nil {
		t.Fatal(err)
	}
	shadow := "sha256:" + strings.Repeat("b", 64)
	provider := productioncontrol.BackupExecutionObserver{SystemID: systemID, Database: databaseID, Role: reader}
	requireUnobservable := func(cluster, digest string) {
		t.Helper()
		if _, err := provider.ObserveMaintenanceFreeze(ctx, observerDB, cluster, digest); err == nil {
			t.Fatal("unfrozen, mismatched or weakened provider fence produced evidence")
		}
	}
	requireUnobservable("fixture", shadow)
	freeze := func(database, owner, shadow string, ownerAt *time.Time) (time.Time, error) {
		var at time.Time
		err := db.QueryRowContext(ctx, `SELECT fugue_backup_execution.freeze_maintenance_handoff_v1($1,$2,$3,$4,$5,$6)`,
			"fixture", systemID, database, owner, ownerAt, shadow).Scan(&at)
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
	_, err = freeze(databaseID, "api", shadow, nil)
	expectCode(err, "40001")
	if err := pre.Rollback(); err != nil {
		t.Fatal(err)
	}
	_, err = freeze("wrong_database", "api", shadow, nil)
	expectCode(err, "40001")
	var expectedAt *time.Time
	if expectedOwner == "worker" {
		transferred := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
		expectedAt = &transferred
		run(`INSERT INTO public.fugue_meta(key,value,updated_at) VALUES
		    ('backup-maintenance-writer/v1','worker',$1),('backup-maintenance-handoff/job/v1','preview',$1)`, transferred)
		_, err = freeze(databaseID, expectedOwner, shadow, expectedAt)
		expectCode(err, "40001")
		run(`INSERT INTO public.fugue_storage_maintenance_jobs(id,kind,scope_id,status,updated_at,body)
		    VALUES ('preview','retention','','running',now(),jsonb_build_object('id','preview','kind','retention',
		        'status','running','execute',false,'attempts',1,'created_at',$1::timestamptz))`, transferred)
		_, err = freeze(databaseID, expectedOwner, shadow, expectedAt)
		expectCode(err, "40001")
		run(`UPDATE public.fugue_storage_maintenance_jobs SET status='succeeded',
		    body=body || '{"status":"succeeded","result":{"preview":false}}'`)
		_, err = freeze(databaseID, expectedOwner, shadow, expectedAt)
		expectCode(err, "40001")
		run(`UPDATE public.fugue_storage_maintenance_jobs SET body=jsonb_set(body,'{result,preview}','true')`)
		_, err = freeze(databaseID, "api", shadow, expectedAt)
		expectCode(err, "40001")
	}
	stale := time.Now().Add(-2 * time.Minute)
	_, err = freeze(databaseID, expectedOwner, shadow, &stale)
	expectCode(err, "40001")
	at, err := freeze(databaseID, expectedOwner, shadow, expectedAt)
	if err != nil || at.IsZero() {
		t.Fatalf("exact frozen predecessor was rejected: %v", err)
	}
	observation, err := provider.ObserveMaintenanceFreeze(ctx, observerDB, "fixture", shadow)
	if err != nil || observation.Owner != expectedOwner || !observation.FrozenAt.Equal(at) ||
		observation.ObservedAt.Before(at) || observation.ClusterID != "fixture" || observation.ShadowDigest != shadow ||
		(expectedAt == nil && observation.OwnerAt != nil) ||
		(expectedAt != nil && (observation.OwnerAt == nil || !observation.OwnerAt.Equal(*expectedAt))) {
		t.Fatalf("exact provider freeze could not be read independently: %+v, %v", observation, err)
	}
	requireUnobservable("other", shadow)
	requireUnobservable("fixture", "sha256:"+strings.Repeat("c", 64))
	_, err = observerDB.ExecContext(ctx, `SELECT * FROM fugue_backup_execution.native_maintenance_freeze_v1`)
	expectCode(err, "42501")
	_, err = observerDB.ExecContext(ctx, `SELECT fugue_backup_execution.freeze_maintenance_handoff_v1($1,$2,$3,$4,$5,$6)`,
		"fixture", systemID, databaseID, expectedOwner, expectedAt, shadow)
	expectCode(err, "42501")
	run(`ALTER TABLE public.fugue_meta DISABLE TRIGGER native_maintenance_handoff_rows`)
	requireUnobservable("fixture", shadow)
	run(`ALTER TABLE public.fugue_meta ENABLE ALWAYS TRIGGER native_maintenance_handoff_rows`)
	run(`GRANT SELECT ON public.fugue_meta TO fixture_backup_maintenance_reader`)
	requireUnobservable("fixture", shadow)
	run(`REVOKE SELECT ON public.fugue_meta FROM fixture_backup_maintenance_reader`)
	replay, err := freeze(databaseID, expectedOwner, shadow, expectedAt)
	if err != nil || !replay.Equal(at) {
		t.Fatalf("idempotent freeze changed the provider checkpoint: %v", err)
	}
	_, err = freeze(databaseID, expectedOwner, "sha256:"+strings.Repeat("c", 64), expectedAt)
	expectCode(err, "40001")
	if _, err := conn.ExecContext(ctx, `INSERT INTO public.fugue_meta(key,value) VALUES ('unrelated','ordinary')`); err != nil {
		t.Fatalf("freeze interfered with unrelated metadata: %v", err)
	}
	for _, query := range []string{
		`INSERT INTO public.fugue_meta(key,value) VALUES ('backup-maintenance-writer/v1','other') ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value`,
		`INSERT INTO public.fugue_meta(key,value) VALUES ('backup-maintenance-handoff/job/v1','retention') ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value`,
		`UPDATE public.fugue_meta SET key='backup-maintenance-handoff/job/v1' WHERE key='unrelated'`,
		`TRUNCATE public.fugue_meta`,
	} {
		_, err := conn.ExecContext(ctx, query)
		expectCode(err, "42501")
	}
	_, err = db.ExecContext(ctx, `DELETE FROM fugue_backup_execution.native_maintenance_freeze_v1`)
	expectCode(err, "55000")
	var owner string
	if err := db.QueryRowContext(ctx, `SELECT fugue_backup_execution.maintenance_owner_v1()`).Scan(&owner); err != nil || owner != expectedOwner {
		t.Fatalf("freeze changed maintenance ownership: %s, %v", owner, err)
	}
}
