package productioncontrol

import (
	"database/sql"
	"errors"
	"strings"
	"testing"

	"fugue/internal/testpostgres"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestRenderBackupFreezeAuditStagingSQLRefusesInvalidIdentity(t *testing.T) {
	for _, input := range [][2]string{{"01", "journal"}, {"1", "journal'; SELECT 1;--"}} {
		if _, err := RenderBackupFreezeAuditStagingSQL(input[0], input[1]); err == nil {
			t.Fatal("accepted an invalid primary identity")
		}
	}
}

func TestPostgresStageBackupFreezeAudit(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	ctx := t.Context()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	console, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer console.Close(ctx)
	run := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	var systemID, database string
	if err := db.QueryRowContext(ctx, `SELECT system_identifier::text, current_database() FROM pg_control_system()`).Scan(&systemID, &database); err != nil {
		t.Fatal(err)
	}
	if err := ApplySchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	const down = `ALTER TABLE fugue_control.audit DROP CONSTRAINT audit_event_kind_v4;
		ALTER TABLE fugue_control.audit ADD CONSTRAINT audit_event_kind_v3 CHECK (kind IN (
			'intent.recorded', 'approval.recorded', 'execution.claimed', 'execution.launched', 'execution.completed',
			'topology.participation_activated'
		));`
	run(down + `
		INSERT INTO fugue_control.intents VALUES ('existing', 'test', 'resource', 'request', '{}', '{}');
		INSERT INTO fugue_control.audit(kind,subject_digest,intent_digest,actor)
		VALUES ('intent.recorded','existing','existing','previous-actor');
		GRANT SELECT ON fugue_control.audit TO PUBLIC;`)
	fingerprint := func() string {
		t.Helper()
		var got string
		err := db.QueryRowContext(ctx, `SELECT json_build_array(c.oid,c.relacl,
			(SELECT json_agg(row_to_json(a)) FROM fugue_control.audit a),
			to_regnamespace('fugue_backup_execution') IS NULL)::text
			FROM pg_class c WHERE c.oid='fugue_control.audit'::regclass`).Scan(&got)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	before := fingerprint()
	version := func(want string) {
		t.Helper()
		var got string
		if err := db.QueryRowContext(ctx, `SELECT conname FROM pg_constraint
		  WHERE conrelid='fugue_control.audit'::regclass AND conname LIKE 'audit_event_kind_%'`).Scan(&got); err != nil || got != want {
			t.Fatalf("expected audit %s, got %s: %v", want, got, err)
		}
	}
	stage := func(system, dbName, code, message string) {
		t.Helper()
		script, err := RenderBackupFreezeAuditStagingSQL(system, dbName)
		if err != nil {
			t.Fatal(err)
		}
		_, err = console.Exec(ctx, script, pgx.QueryExecModeSimpleProtocol)
		if code == "" {
			if err != nil {
				t.Fatal(err)
			}
			return
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != code || !strings.Contains(pgErr.Message, message) {
			t.Fatalf("expected %s mentioning %q, got %v", code, message, err)
		}
		if _, err := console.Exec(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
	}
	wrongSystem := "1"
	if systemID == wrongSystem {
		wrongSystem = "2"
	}
	stage(wrongSystem, database, "P0001", "pinned primary")
	stage(systemID, "other_database", "P0001", "pinned primary")
	version("audit_event_kind_v3")
	for _, lock := range []string{
		`SELECT pg_advisory_xact_lock(hashtextextended('fugue.production.schema',0))`,
		`LOCK TABLE fugue_control.audit IN ACCESS SHARE MODE`,
	} {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, lock); err != nil {
			t.Fatal(err)
		}
		stage(systemID, database, "55P03", "")
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		version("audit_event_kind_v3")
	}
	run(`ALTER TABLE fugue_control.audit ADD CONSTRAINT unexpected_kind CHECK (kind <> 'test')`)
	stage(systemID, database, "P0001", "supported v3 or v4")
	run(`ALTER TABLE fugue_control.audit DROP CONSTRAINT unexpected_kind`)
	for range 2 {
		stage(systemID, database, "", "")
		version("audit_event_kind_v4")
		if got := fingerprint(); got != before {
			t.Fatalf("staging changed audit rows, ACL, identity or provider schema: %s -> %s", before, got)
		}
	}
	run(`INSERT INTO fugue_control.audit(kind,subject_digest,intent_digest,actor)
		VALUES ('maintenance.backup_frozen','test-subject','existing','test-dispatcher')`)
}
