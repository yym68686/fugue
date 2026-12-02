package providergate

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	const queueOwner = "fixture_backup_maintenance_queue_owner"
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
		CREATE ROLE ` + queueOwner + ` NOLOGIN;
		ALTER TABLE public.fugue_storage_maintenance_jobs OWNER TO ` + queueOwner + `;
		CREATE VIEW fugue_backup_execution.worker_observation_v1 WITH (security_barrier=true) AS
		    SELECT 'worker'::text AS owner;
		CREATE ROLE fixture_backup_maintenance_legacy LOGIN NOINHERIT PASSWORD '` + legacyPassword + `';
		CREATE ROLE fixture_backup_maintenance_reader LOGIN NOINHERIT PASSWORD '` + legacyPassword + `';
		GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON public.fugue_meta TO fixture_backup_maintenance_legacy;`)
	t.Cleanup(func() {
		if _, err := db.Exec(`DROP OWNED BY fixture_backup_maintenance_legacy, fixture_backup_maintenance_reader;
			DROP ROLE fixture_backup_maintenance_legacy, fixture_backup_maintenance_reader;
			REASSIGN OWNED BY ` + queueOwner + ` TO CURRENT_USER; DROP ROLE ` + queueOwner); err != nil {
			t.Error(err)
		}
	})
	// The store suite exercises the real retention view and capabilities.
	// This projection lets the fixture force drift at the write boundary.
	run(`CREATE TABLE public.fixture_maintenance_observation (
		owner_at timestamptz, retention_at timestamptz, capable boolean
	);
	CREATE VIEW fugue_backup_execution.maintenance_observation_v1 WITH (security_barrier=true) AS
	SELECT 'worker'::text AS owner, owner_at, 'worker'::text AS execution_owner, statement_timestamp() AS observed_at,
		0::bigint AS queued, 0::bigint AS running, 0::bigint AS retrying, capable AS worker_queue_capable,
		jsonb_build_object('status','succeeded','attempts',1,'updatedAt',owner_at,'preview',true) AS handoff,
		CASE WHEN retention_at IS NOT NULL THEN jsonb_build_object('createdAt',retention_at,'finishedAt',retention_at)
		END AS last_retention FROM public.fixture_maintenance_observation;
	GRANT USAGE ON SCHEMA fugue_backup_execution TO fixture_backup_maintenance_reader;
	GRANT SELECT ON fugue_backup_execution.maintenance_observation_v1 TO fixture_backup_maintenance_reader;
	GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO fixture_backup_maintenance_reader`)
	if err := productioncontrol.ApplySchema(ctx, db); err != nil {
		t.Fatal(err)
	}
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
	readGuards := func(want int) {
		t.Helper()
		var got int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pg_trigger
			WHERE tgrelid='public.fugue_meta'::regclass AND tgname LIKE 'native_maintenance_handoff_%'`).Scan(&got); err != nil || got != want {
			t.Fatalf("shared metadata guards=%d, want %d: %v", got, want, err)
		}
	}
	stage := func(database, code string) {
		t.Helper()
		script, err := RenderBackupMaintenanceProviderStagingSQL(systemID, database)
		if err != nil {
			t.Fatal(err)
		}
		admin, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer admin.Close(ctx)
		_, err = admin.Exec(ctx, script, pgx.QueryExecModeSimpleProtocol)
		if code != "" {
			expectCode(err, code)
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if expectedOwner == "worker" {
		stage("other_database", "P0001")
		run(`ALTER DEFAULT PRIVILEGES IN SCHEMA fugue_backup_execution
			GRANT SELECT ON TABLES TO fixture_backup_maintenance_legacy`)
		stage(databaseID, "P0001")
		run(`ALTER DEFAULT PRIVILEGES IN SCHEMA fugue_backup_execution
			REVOKE SELECT ON TABLES FROM fixture_backup_maintenance_legacy`)
		// A real legacy transaction can already hold a write lock. Pre-stage
		// must not block it, install a trigger, or modify the shared table.
		ongoing, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		defer ongoing.Rollback()
		if _, err := ongoing.ExecContext(ctx, `INSERT INTO public.fugue_meta(key,value)
			VALUES ('backup-maintenance-writer/v1','worker')`); err != nil {
			t.Fatal(err)
		}
		stage(databaseID, "")
		readGuards(0)
		if _, err := ongoing.ExecContext(ctx, `DELETE FROM public.fugue_meta WHERE key='backup-maintenance-writer/v1'`); err != nil {
			t.Fatalf("staging changed an in-progress legacy handoff: %v", err)
		}
		if err := ongoing.Commit(); err != nil {
			t.Fatal(err)
		}
		stage(databaseID, "P0001")
	} else {
		for range 2 {
			if err := ApplyBackupMaintenanceSchema(ctx, db); err != nil {
				t.Fatal(err)
			}
		}
	}
	readGuards(0)
	run(`GRANT SELECT ON fugue_backup_execution.maintenance_freeze_observation_v1 TO fixture_backup_maintenance_reader`)
	evidenceDirectory := t.TempDir()
	saveEvidence := func(raw []byte) string {
		t.Helper()
		ref := fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
		if err := os.WriteFile(filepath.Join(evidenceDirectory, ref[7:]+".json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
		return ref
	}
	shadow := saveEvidence([]byte(`{"fixture":"reviewed shadow"}`))
	revocation := saveEvidence([]byte(`{"fixture":"revocation"}`))
	source, err := productioncontrol.OpenWitnessDirectory(evidenceDirectory)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	provider := productioncontrol.BackupExecutionObserver{SystemID: systemID, Database: databaseID, Role: reader}
	observeDrainage := func(shadow, revoked string) (productioncontrol.BackupMaintenanceDrainage, error) {
		return provider.ObserveMaintenanceDrainage(ctx, observerDB, source, "fixture", shadow, revoked)
	}
	requireUnobservable := func(cluster, digest string) {
		t.Helper()
		if _, err := provider.ObserveMaintenanceFreeze(ctx, observerDB, cluster, digest); err == nil {
			t.Fatal("unfrozen, mismatched or weakened provider fence produced evidence")
		}
	}
	requireUnobservable("fixture", shadow)
	if _, err := observeDrainage(shadow, revocation); err == nil {
		t.Fatal("unfrozen provider produced a drainage observation")
	}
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
		run(`UPDATE public.fugue_storage_maintenance_jobs SET updated_at=$1, body=jsonb_set(body,'{result,preview}','true')`, transferred)
		_, err = freeze(databaseID, "api", shadow, expectedAt)
		expectCode(err, "40001")
	}
	stale := time.Now().Add(-2 * time.Minute)
	_, err = freeze(databaseID, expectedOwner, shadow, &stale)
	expectCode(err, "40001")
	var at time.Time
	var freezeIntent, freezeApproval string
	if expectedOwner == "worker" {
		run(`INSERT INTO public.fixture_maintenance_observation VALUES ($1,$2,true)`, expectedAt, expectedAt.Add(time.Second))
		const intakeRole = "fixture_backup_maintenance_intake"
		const recorderRole = "fixture_backup_maintenance_recorder"
		const dispatcherRole = "fixture_backup_maintenance_dispatch"
		const members = intakeRole + "," + recorderRole + "," + dispatcherRole
		roleSQL, err := RenderBackupMaintenanceJournalRolesSQL(systemID, databaseID, intakeRole, recorderRole, dispatcherRole)
		if err != nil {
			t.Fatal(err)
		}
		stageRoles := func(code string) {
			t.Helper()
			admin, err := pgx.Connect(ctx, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer admin.Close(ctx)
			_, err = admin.Exec(ctx, roleSQL, pgx.QueryExecModeSimpleProtocol)
			if code != "" {
				expectCode(err, code)
			} else if err != nil {
				t.Fatal(err)
			}
		}
		run(`GRANT SELECT ON public.fixture_maintenance_observation TO PUBLIC`)
		stageRoles("P0001")
		run(`REVOKE SELECT ON public.fixture_maintenance_observation FROM PUBLIC`)
		stageRoles("")
		t.Cleanup(func() {
			if _, err := db.Exec(`DROP OWNED BY ` + members + `; DROP ROLE ` + members); err != nil {
				t.Error(err)
			}
		})
		stageRoles("P0001")
		roleDB := func(role string) *sql.DB {
			cfg := config.Copy()
			cfg.User = role
			return stdlib.OpenDB(*cfg)
		}
		intakeDB, recorderDB, dispatcherDB := roleDB(intakeRole), roleDB(recorderRole), roleDB(dispatcherRole)
		defer intakeDB.Close()
		defer recorderDB.Close()
		defer dispatcherDB.Close()
		for _, principal := range []*sql.DB{intakeDB, recorderDB, dispatcherDB} {
			if err := principal.PingContext(ctx); err == nil {
				t.Fatal("staged role accepted a login")
			}
		}
		for _, role := range []string{intakeRole, recorderRole, dispatcherRole} {
			run("ALTER ROLE " + role + " LOGIN PASSWORD '" + legacyPassword + "'")
		}
		for _, tc := range []struct {
			db  *sql.DB
			sql string
		}{
			{intakeDB, "SELECT * FROM fugue_control.approvals"},
			{recorderDB, "INSERT INTO fugue_control.intents SELECT * FROM fugue_control.intents WHERE false"},
			{dispatcherDB, "INSERT INTO fugue_control.approvals SELECT * FROM fugue_control.approvals WHERE false"},
			{dispatcherDB, "SELECT * FROM public.fugue_meta"},
			{conn, "SET ROLE " + dispatcherRole},
		} {
			_, err := tc.db.ExecContext(ctx, tc.sql)
			expectCode(err, "42501")
		}
		pub, ownerKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		trust := productioncontrol.Approvers{"fixture-owner": {ClusterID: "fixture", PublicKey: pub}}
		intakeJournal, err := productioncontrol.NewJournal(intakeDB, nil)
		if err != nil {
			t.Fatal(err)
		}
		approvalJournal, err := productioncontrol.NewJournal(recorderDB, trust)
		if err != nil {
			t.Fatal(err)
		}
		dispatcher, err := productioncontrol.NewJournal(dispatcherDB, trust)
		if err != nil {
			t.Fatal(err)
		}
		query, err := os.ReadFile("../../schemamigrate/backup_maintenance_shadow.sql")
		if err != nil {
			t.Fatal(err)
		}
		readTx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		defer readTx.Rollback()
		var shadowReport []byte
		if err := readTx.QueryRowContext(ctx, string(query)).Scan(&shadowReport); err != nil {
			t.Fatal(err)
		}
		if err := readTx.Commit(); err != nil {
			t.Fatal(err)
		}
		shadow = saveEvidence(shadowReport)
		live, err := provider.ObserveMaintenance(ctx, observerDB)
		if err != nil {
			t.Fatal(err)
		}
		submission, err := productioncontrol.DraftBackupMaintenanceFreeze("fixture", "reviewed-freeze", live, shadowReport)
		if err != nil {
			t.Fatal(err)
		}
		entry, err := intakeJournal.RecordIntent(ctx, "fixture-operator", submission.Intent, submission.Payload)
		if err != nil {
			t.Fatal(err)
		}
		freezeIntent = entry.Digest
		apply := func(cluster, approval string) (productioncontrol.Recorded, error) {
			return dispatcher.ApplyBackupMaintenanceFreeze(ctx, cluster, "fixture-dispatch", freezeIntent, approval)
		}
		if _, err := apply("fixture", "sha256:"+strings.Repeat("c", 64)); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("missing approval must fail closed: %v", err)
		}
		readGuards(0)
		decision, err := productioncontrol.SignApproval(submission.Intent, "fixture-owner", ownerKey, time.Now(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		entry, err = approvalJournal.RecordApproval(ctx, decision)
		if err != nil {
			t.Fatal(err)
		}
		freezeApproval = entry.Digest
		_, err = apply("fixture", freezeApproval)
		expectCode(err, "42501")
		readGuards(0)
		run(`GRANT EXECUTE ON FUNCTION fugue_backup_execution.apply_approved_maintenance_freeze_v1(text,text,text)
			TO ` + dispatcherRole)
		if _, err := apply("other", freezeApproval); err == nil {
			t.Fatal("wrong cluster accepted the approval")
		}
		unsigned, err := productioncontrol.NewJournal(dispatcherDB, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := unsigned.ApplyBackupMaintenanceFreeze(ctx, "fixture", "fixture-dispatch", freezeIntent, freezeApproval); err == nil {
			t.Fatal("journal approval was accepted without a trusted signing key")
		}
		_, err = observerDB.ExecContext(ctx, `SELECT fugue_backup_execution.apply_approved_maintenance_freeze_v1($1,$2,$3)`,
			freezeIntent, freezeApproval, "fixture-observer")
		expectCode(err, "42501")
		run(`GRANT INSERT (envelope) ON fugue_control.approvals TO fixture_backup_maintenance_dispatch`)
		_, err = apply("fixture", freezeApproval)
		expectCode(err, "42501")
		run(`REVOKE INSERT (envelope) ON fugue_control.approvals FROM fixture_backup_maintenance_dispatch`)
		run("GRANT " + recorderRole + " TO " + dispatcherRole)
		_, err = apply("fixture", freezeApproval)
		expectCode(err, "42501")
		run("REVOKE " + recorderRole + " FROM " + dispatcherRole)
		run(`UPDATE public.fixture_maintenance_observation SET capable=false`)
		_, err = apply("fixture", freezeApproval)
		expectCode(err, "40001")
		requireUnobservable("fixture", shadow)
		readGuards(0)
		run(`UPDATE public.fixture_maintenance_observation SET capable=true`)
		run(`CREATE TRIGGER native_maintenance_handoff_rows BEFORE DELETE ON public.fugue_meta
			FOR EACH ROW EXECUTE FUNCTION fugue_backup_execution.guard_maintenance_handoff_v1()`)
		_, err = apply("fixture", freezeApproval)
		expectCode(err, "40001")
		readGuards(1)
		run(`DROP TRIGGER native_maintenance_handoff_rows ON public.fugue_meta`)
		busy, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer busy.Rollback()
		if _, err := busy.ExecContext(ctx, `LOCK TABLE public.fugue_meta IN ROW EXCLUSIVE MODE`); err != nil {
			t.Fatal(err)
		}
		_, err = apply("fixture", freezeApproval)
		expectCode(err, "40001")
		if err := busy.Rollback(); err != nil {
			t.Fatal(err)
		}
		readGuards(0)
		run(`ALTER TABLE fugue_control.audit ADD CONSTRAINT fixture_reject_freeze_audit CHECK (kind<>'maintenance.backup_frozen')`)
		_, err = apply("fixture", freezeApproval)
		expectCode(err, "23514")
		requireUnobservable("fixture", shadow)
		readGuards(0)
		run(`ALTER TABLE fugue_control.audit DROP CONSTRAINT fixture_reject_freeze_audit`)
		if applied, err := apply("fixture", freezeApproval); err != nil || !applied.Created {
			t.Fatalf("signed freeze rejected: %v", err)
		}
		readGuards(2)
		var activeShadow []byte
		if err := db.QueryRowContext(ctx, string(query)).Scan(&activeShadow); err != nil {
			t.Fatal(err)
		}
		activeLive, err := provider.ObserveMaintenance(ctx, observerDB)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := productioncontrol.DraftBackupMaintenanceFreeze("fixture", "another-freeze", activeLive, activeShadow); err == nil ||
			!strings.Contains(string(activeShadow), `"freezeInstalled": true`) {
			t.Fatal("shadow did not distinguish signed activation from private staging")
		}
		if replay, err := apply("fixture", freezeApproval); err != nil || replay.Created {
			t.Fatalf("approval replay was not idempotent: %v", err)
		}
		if _, err := apply("fixture", "sha256:"+strings.Repeat("c", 64)); err == nil {
			t.Fatal("different decision replayed the freeze")
		}
		var audited int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM fugue_control.audit WHERE
			kind='maintenance.backup_frozen' AND subject_digest=$1 AND intent_digest=$2 AND actor='fixture-dispatch'`,
			freezeApproval, freezeIntent).Scan(&audited); err != nil || audited != 1 {
			t.Fatalf("freeze must have exactly one bound audit event: %d %v", audited, err)
		}
		if err := db.QueryRowContext(ctx, `SELECT frozen_at FROM fugue_backup_execution.native_maintenance_freeze_v1`).Scan(&at); err != nil {
			t.Fatal(err)
		}
		_, receiptErr := db.ExecContext(ctx, `DELETE FROM fugue_backup_execution.native_maintenance_freeze_receipt_v1`)
		expectCode(receiptErr, "55000")
	} else {
		at, err = freeze(databaseID, expectedOwner, shadow, expectedAt)
		if err != nil {
			t.Fatalf("exact frozen predecessor was rejected: %v", err)
		}
	}
	if at.IsZero() {
		t.Fatal("exact frozen predecessor has no timestamp")
	}
	observation, err := provider.ObserveMaintenanceFreeze(ctx, observerDB, "fixture", shadow)
	if err != nil || observation.Owner != expectedOwner || !observation.FrozenAt.Equal(at) ||
		observation.IntentDigest != freezeIntent || observation.ApprovalDigest != freezeApproval ||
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
	if expectedOwner != "worker" {
		if _, err := observeDrainage(shadow, revocation); err == nil {
			t.Fatal("API-owned freeze produced a Worker drainage observation")
		}
		return
	}
	if _, err := observeDrainage(shadow, "sha256:"+strings.Repeat("c", 64)); err == nil {
		t.Fatal("drainage accepted a missing revocation record")
	}
	lockKeys := []string{"fugue-storage-maintenance-v1", "backup-maintenance-writer/v1", "backup-execution/owner/v1"}
	withBlockedLock := func(key string, check func() error) {
		t.Helper()
		// An independent connection must hold the lock to prevent reentrancy.
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, key); err != nil {
			t.Fatal(err)
		}
		if err := check(); !errors.Is(err, productioncontrol.ErrResourceDrift) {
			t.Fatalf("busy %s lock did not reject the operation: %v", key, err)
		}
	}
	for _, key := range lockKeys {
		withBlockedLock(key, func() error {
			_, err := observeDrainage(shadow, revocation)
			return err
		})
	}
	drainage, err := observeDrainage(shadow, revocation)
	if err != nil {
		t.Fatalf("exact signed freeze did not produce lock drainage evidence: %v", err)
	}
	saveDrainage := func(report productioncontrol.BackupMaintenanceDrainage) string {
		t.Helper()
		raw, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		return saveEvidence(raw)
	}
	run(`UPDATE public.fixture_maintenance_observation SET retention_at=NULL`)
	authority := productioncontrol.BackupMaintenanceBaselineEvidence{
		ShadowDigest: shadow, CredentialRevocationDigest: revocation,
		RequestDrainageDigest:    saveDrainage(drainage),
		RollbackContinuityDigest: saveEvidence([]byte(`{"fixture":"rollback"}`)),
	}
	scope := productioncontrol.Scope{ClusterID: "fixture", ResourceID: productioncontrol.BackupMaintenanceQueueResource}
	draft := func(e productioncontrol.BackupMaintenanceBaselineEvidence) (productioncontrol.ExecutionWitness, error) {
		return productioncontrol.DraftBackupMaintenanceBaseline(ctx, scope, provider, observerDB, e, source, "fixture-witness", time.Now())
	}
	if _, err := draft(authority); err == nil {
		t.Fatal("anchoring accepted a Worker with only preview evidence")
	}
	run(`UPDATE public.fixture_maintenance_observation SET retention_at=statement_timestamp()`)
	wrongApproval, wrongRevocation, beforeFreeze := drainage, drainage, drainage
	wrongApproval.Freeze.ApprovalDigest = "sha256:" + strings.Repeat("c", 64)
	wrongRevocation.CredentialRevocation = authority.RollbackContinuityDigest
	beforeFreeze.ObservedAt, beforeFreeze.Freeze.ObservedAt = at, at
	for _, ref := range []string{saveEvidence([]byte(`{"fixture":"drainage"}`)), saveDrainage(wrongApproval),
		saveDrainage(wrongRevocation), saveDrainage(beforeFreeze)} {
		bad := authority
		bad.RequestDrainageDigest = ref
		if _, err := draft(bad); err == nil {
			t.Fatal("anchoring accepted invalid or mismatched drainage")
		}
	}
	witness, err := draft(authority)
	if err != nil {
		t.Fatal(err)
	}
	witness.ExpiresAt = witness.ObservedAt + 60
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := witness.SigningInput()
	if err != nil {
		t.Fatal(err)
	}
	witness.Signature = ed25519.Sign(private, payload)
	raw, _, err := productioncontrol.EncodeExecutionWitness(witness)
	if err != nil {
		t.Fatal(err)
	}
	baseline := productioncontrol.Baseline{Scope: scope, EvidenceDigest: saveEvidence(raw),
		Verified: productioncontrol.Version{Generation: witness.Generation, Digest: witness.VerifiedDigest}}
	const journalRole = "fixture_backup_maintenance_journal"
	run(`CREATE ROLE fixture_backup_maintenance_journal LOGIN NOINHERIT PASSWORD '` + legacyPassword + `';
		GRANT USAGE ON SCHEMA fugue_control, fugue_backup_execution TO fixture_backup_maintenance_journal;
		GRANT SELECT, INSERT ON fugue_control.resource_baselines TO fixture_backup_maintenance_journal;
		GRANT SELECT ON fugue_control.execution_claims, fugue_control.execution_results, fugue_control.audit
		    TO fixture_backup_maintenance_journal;
		GRANT SELECT ON fugue_backup_execution.maintenance_freeze_observation_v1,
		    fugue_backup_execution.maintenance_observation_v1 TO fixture_backup_maintenance_journal;
		GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO fixture_backup_maintenance_journal`)
	t.Cleanup(func() {
		if _, err := db.Exec(`DROP OWNED BY fixture_backup_maintenance_journal; DROP ROLE fixture_backup_maintenance_journal`); err != nil {
			t.Error(err)
		}
	})
	journalConfig := config.Copy()
	journalConfig.User = journalRole
	journalDB := stdlib.OpenDB(*journalConfig)
	defer journalDB.Close()
	journal, err := productioncontrol.NewJournal(journalDB, nil)
	if err != nil {
		t.Fatal(err)
	}
	importBaseline := func(e productioncontrol.BackupMaintenanceBaselineEvidence) (bool, error) {
		return journal.ImportBackupMaintenanceBaseline(ctx, baseline, provider, observerDB, e, source, witness.KeyID, pub)
	}
	missing := authority
	missing.CredentialRevocationDigest = "sha256:" + strings.Repeat("c", 64)
	if _, err := importBaseline(missing); err == nil {
		t.Fatal("accepted a freeze without retained revocation evidence")
	}
	_, wrongKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := journal.ImportBackupMaintenanceBaseline(ctx, baseline, provider, observerDB, authority, source,
		witness.KeyID, wrongKey.Public().(ed25519.PublicKey)); err == nil {
		t.Fatal("accepted a witness signed by a different key")
	}
	run(`UPDATE fugue_control.audit SET subject_digest=intent_digest WHERE kind='maintenance.backup_frozen'`)
	if _, err := importBaseline(authority); !errors.Is(err, productioncontrol.ErrResourceDrift) {
		t.Fatalf("journal accepted a baseline without the original freeze audit: %v", err)
	}
	run(`UPDATE fugue_control.audit SET subject_digest=$1 WHERE kind='maintenance.backup_frozen'`, freezeApproval)
	for _, key := range lockKeys {
		withBlockedLock(key, func() error {
			_, err := importBaseline(authority)
			return err
		})
	}
	if created, err := importBaseline(authority); err != nil || !created {
		t.Fatalf("exact Worker baseline was rejected: %v", err)
	}
	if created, err := importBaseline(authority); err != nil || created {
		t.Fatalf("retry was not idempotent: %v", err)
	}
	state, err := journal.ReadResource(ctx, scope)
	if err != nil || state.Baseline != baseline {
		t.Fatalf("unexpected durable baseline: %+v, %v", state, err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO fugue_control.execution_claims
		(cluster_id,resource_id,fence,intent_digest,approval_digest,actor) VALUES
		($1,$2,1,'fixture-intent','fixture-approval','fixture-actor')`, scope.ClusterID, scope.ResourceID)
	expectCode(err, "23514")
}
