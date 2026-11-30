package dbimportworker

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/appdbimport"
	"fugue/internal/productioncontrol"
	"fugue/internal/productioncontrol/providergate"

	"github.com/jackc/pgx/v5/pgconn"
)

// Use a fresh PostgreSQL database and roles in a disposable instance, not a
// clone of the store fixture: activation attaches triggers to fixed tables.
func TestAppDatabaseImportActivationPostgres(t *testing.T) {
	dsn := os.Getenv("FUGUE_IMPORT_FENCE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set FUGUE_IMPORT_FENCE_TEST_DATABASE_URL to a fresh local PostgreSQL instance")
	}
	u, err := url.Parse(dsn)
	if err != nil || u.Scheme != "postgresql" || u.Hostname() != "127.0.0.1" ||
		u.Path != "/fugue_test_import_fence" || u.RawQuery != "sslmode=disable" {
		t.Fatal("requires a fresh loopback fugue_test_import_fence database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(3)
	var fresh bool
	if err := db.QueryRowContext(ctx, `
SELECT NOT EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public')
   AND NOT EXISTS (SELECT FROM pg_roles WHERE rolname IN
       ('fugue_app_db_import_definer','fugue_app_db_import_worker','fixture_old_api'))
`).Scan(&fresh); err != nil || !fresh {
		t.Fatalf("database must be a fresh fixture: %v", err)
	}
	mustExec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	mustExec(`
CREATE ROLE fugue_app_db_import_definer NOLOGIN NOINHERIT;
CREATE ROLE fugue_app_db_import_worker LOGIN NOINHERIT;
CREATE ROLE fixture_old_api LOGIN NOINHERIT;
ALTER DATABASE fugue_test_import_fence OWNER TO fixture_old_api;
CREATE TABLE public.fugue_meta (key text PRIMARY KEY, value text NOT NULL, updated_at timestamptz NOT NULL);
CREATE TABLE public.fugue_tenants (id text PRIMARY KEY, status text NOT NULL);
CREATE TABLE public.fugue_source_uploads (id text PRIMARY KEY, tenant_id text NOT NULL, filename text NOT NULL, archive_bytes bytea NOT NULL);
CREATE TABLE public.fugue_apps (id text PRIMARY KEY, tenant_id text NOT NULL, name text NOT NULL,
    spec_json jsonb NOT NULL DEFAULT '{}', status_json jsonb NOT NULL DEFAULT '{}');
CREATE TABLE public.fugue_service_bindings (id text PRIMARY KEY, tenant_id text NOT NULL,
    app_id text NOT NULL, service_id text NOT NULL, created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE public.fugue_backing_services (id text PRIMARY KEY, tenant_id text NOT NULL, owner_app_id text,
    type text, provisioner text, status text, spec_json jsonb);
CREATE TABLE public.fugue_operations (app_id text, type text, status text);
CREATE TABLE public.fugue_app_database_import_jobs (
  id text PRIMARY KEY, status text NOT NULL, started_at timestamptz, completed_at timestamptz,
  tenant_id text, app_id text, source_upload_id text, created_at timestamptz NOT NULL DEFAULT now(),
  result_message text NOT NULL DEFAULT '', error_message text NOT NULL DEFAULT '',
  logs_json jsonb NOT NULL DEFAULT '[]',
  format text NOT NULL DEFAULT 'sql', clean boolean NOT NULL DEFAULT false, updated_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE public.fugue_meta OWNER TO fixture_old_api;
ALTER TABLE public.fugue_app_database_import_jobs OWNER TO fixture_old_api;
GRANT USAGE ON SCHEMA public TO fixture_old_api, fugue_app_db_import_definer;
GRANT SELECT, INSERT, UPDATE ON public.fugue_app_database_import_jobs TO fixture_old_api;
GRANT SELECT, UPDATE ON public.fugue_app_database_import_jobs TO fugue_app_db_import_definer;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.fugue_meta TO fixture_old_api, fugue_app_db_import_definer;
INSERT INTO public.fugue_app_database_import_jobs (id,status) VALUES ('old','running');
INSERT INTO public.fugue_tenants VALUES ('tenant','active'),('held','access-held');
INSERT INTO public.fugue_apps(id,tenant_id,name) VALUES
    ('another-app','tenant','another'),('held-app','held','held'),('fixture-app','tenant','fixture'),
    ('racing-app','tenant','racing'),('blocked-app','tenant','blocked');
INSERT INTO public.fugue_operations VALUES ('blocked-app','database-resize','waiting-agent');
INSERT INTO public.fugue_source_uploads VALUES ('upload','tenant','dump.sql',convert_to('select 1','UTF8'));
INSERT INTO public.fugue_backing_services VALUES
    ('shared','tenant',NULL,'postgres','managed','active',
      '{"postgres":{"service_name":"shared-rw","database":"shared","user":"fixture","password":"shared-password"}}'),
    ('owned','tenant','fixture-app','postgres','managed','active',
      '{"postgres":{"service_name":"old-rw","endpoint_service_name":"stable-rw","database":"owned","user":"fixture","password":"owned-password"}}'),
    ('cross-tenant','held','fixture-app','postgres','managed','active',
      '{"postgres":{"service_name":"private-rw","database":"private","user":"fixture","password":"private-password"}}');
INSERT INTO public.fugue_service_bindings (id,tenant_id,app_id,service_id,created_at) VALUES
    ('shared-binding','tenant','fixture-app','shared',now()-interval '1 minute'),
    ('owned-binding','tenant','fixture-app','owned',now());
INSERT INTO public.fugue_app_database_import_jobs(id,status,tenant_id,app_id,source_upload_id)
VALUES ('ready','pending','tenant','another-app',NULL),('held-job','pending','held','held-app',NULL);
`)
	capability, err := os.ReadFile("app_database_import_worker_reads.sql")
	if err != nil {
		t.Fatal(err)
	}
	mustExec(string(capability))
	workerURL := *u
	// A random base32 value also works on CI's password-authenticated fixture.
	password := rand.Text()
	mustExec("ALTER ROLE fugue_app_db_import_worker PASSWORD '" + password + "'")
	workerURL.User = url.UserPassword("fugue_app_db_import_worker", password)
	worker, err := sql.Open("pgx", workerURL.String())
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	if wrong, err := OpenPostgresExecutor(ctx, dsn); err == nil {
		_ = wrong.Close()
		t.Fatal("adapter accepted the general database login")
	}
	adapter, err := OpenPostgresExecutor(ctx, workerURL.String())
	if err != nil {
		t.Fatal(err)
	}
	defer adapter.Close()
	if owner, err := adapter.Owner(ctx); err != nil || owner != "api" {
		t.Fatalf("standby adapter did not observe the API owner: %q %v", owner, err)
	}
	if ids, err := adapter.ListPending(ctx, 3); err != nil || len(ids) != 0 {
		t.Fatalf("standby adapter unexpectedly saw work: %v %v", ids, err)
	}
	mustExec(`GRANT SELECT (id) ON public.fugue_backing_services TO fugue_app_db_import_worker`)
	if owner, err := adapter.Owner(ctx); err == nil || owner != "" {
		t.Fatal("readiness accepted a worker with general table access")
	}
	mustExec(`REVOKE SELECT (id) ON public.fugue_backing_services FROM fugue_app_db_import_worker`)
	checkWorker := func(query, want string, args ...any) {
		t.Helper()
		var got string
		if err := worker.QueryRowContext(ctx, query, args...).Scan(&got); err != nil || got != want {
			t.Fatalf("worker query %s = %q, %v; want %q", query, got, err, want)
		}
	}
	const ownerSQL = "SELECT fugue_app_db_import_worker.owner_v1()"
	const pendingSQL = "SELECT coalesce(string_agg(id,',' ORDER BY id),'') FROM fugue_app_db_import_worker.pending_v1(5) AS id"
	const archiveSQL = "SELECT coalesce(string_agg(filename || ':' || convert_from(archive,'UTF8'),','),'') FROM fugue_app_db_import_worker.archive_v1($1,$2,$3)"
	const connectionSQL = "SELECT coalesce(string_agg(concat_ws(':',service_id,tenant_id,endpoint,database_name,login_name,login_password),','),'') FROM fugue_app_db_import_worker.connection_v1($1,$2)"
	const touchSQL = "SELECT fugue_app_db_import_worker.touch_v1($1,$2,$3)::text"
	const claimSQL = "SELECT coalesce(string_agg(job_id || ':' || import_format || ':' || clean::text,','),'') FROM fugue_app_db_import_worker.claim_v1($1,$2)"
	const recoverSQL = "SELECT fugue_app_db_import_worker.recover_v1(5)::text"
	const appendSQL = "SELECT fugue_app_db_import_worker.append_log_v1($1,$2,$3)::text"
	const completeSQL = "SELECT fugue_app_db_import_worker.complete_v1($1,$2,$3,$4,$5)::text"
	checkWorker(ownerSQL, "api")
	checkWorker(pendingSQL, "")
	checkWorker(archiveSQL, "", "fresh", "lease-1", 16)
	checkWorker(connectionSQL, "", "fresh", "lease-1")
	checkWorker(touchSQL, "false", "old", "lease-1", false)
	checkWorker(claimSQL, "", "ready", "standby-lease")
	checkWorker(recoverSQL, "0")
	checkWorker(appendSQL, "false", "old", "lease-1", "standby log")
	checkWorker(completeSQL, "false", "old", "lease-1", "completed", "standby result", "")
	source, err := os.ReadFile("app_database_import_activate.sql")
	if err != nil {
		t.Fatal(err)
	}
	activate := func() error {
		t.Helper()
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_, err = conn.ExecContext(ctx, string(source))
		if err != nil {
			_, _ = conn.ExecContext(ctx, "ROLLBACK")
		}
		return err
	}
	requireRejected := func(want string) {
		t.Helper()
		if err := activate(); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("activation should reject %q: %v", want, err)
		}
		var exists bool
		if err := db.QueryRowContext(ctx, `
SELECT EXISTS(SELECT FROM public.fugue_meta)
    OR to_regnamespace('fugue_app_db_import_fence') IS NOT NULL
`).Scan(&exists); err != nil || exists {
			t.Fatalf("rejected activation left ownership or a fence behind: %v", err)
		}
	}
	requireRejected("queue still has a running attempt")
	mustExec("UPDATE public.fugue_app_database_import_jobs SET status='completed' WHERE id='old'")
	block, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer block.Rollback()
	if _, err := block.ExecContext(ctx, "UPDATE public.fugue_app_database_import_jobs SET result_message='uncommitted' WHERE id='old'"); err != nil {
		t.Fatal(err)
	}
	requireRejected("could not obtain lock")
	if err := block.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := activate(); err != nil {
		t.Fatal(err)
	}
	checkWorker(ownerSQL, "worker")
	if owner, err := adapter.Owner(ctx); err != nil || owner != "worker" {
		t.Fatalf("active adapter did not observe its writer role: %q %v", owner, err)
	}
	checkWorker(pendingSQL, "ready")
	checkWorker(claimSQL, "", "held-job", "held-lease")
	for _, query := range []string{
		"SELECT key FROM public.fugue_meta",
		"SELECT id FROM public.fugue_app_database_import_jobs",
		"SELECT archive_bytes FROM public.fugue_source_uploads",
		"SELECT spec_json FROM public.fugue_backing_services",
		"SELECT fugue_app_db_import_worker.can_execute_v1()",
		"SELECT fugue_app_db_import_worker.fail_uncertain_v1('fixture-app','fresh',now())",
		"SELECT fugue_app_db_import_worker.lock_attempt_v1('fresh','lease-1')",
		"SET ROLE fugue_app_db_import_definer",
	} {
		var denied *pgconn.PgError
		if _, err := worker.ExecContext(ctx, query); !errors.As(err, &denied) || denied.Code != "42501" {
			t.Fatalf("worker's direct access was not denied: %s: %v", query, err)
		}
	}
	readOwner := func() time.Time {
		t.Helper()
		var owner string
		var activated time.Time
		if err := db.QueryRowContext(ctx, `SELECT value, updated_at FROM public.fugue_meta WHERE key='app-database-import/v1/writer'`).Scan(&owner, &activated); err != nil || owner != "worker" {
			t.Fatalf("activation did not persist worker owner: %q %v", owner, err)
		}
		return activated
	}
	first := readOwner()
	if err := activate(); err != nil || !readOwner().Equal(first) {
		t.Fatalf("activation retry altered ownership: %v", err)
	}
	runAs := func(role, query string) error {
		t.Helper()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, "SET LOCAL ROLE "+role); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return err
		}
		return tx.Commit()
	}
	if err := runAs("fixture_old_api", "INSERT INTO public.fugue_app_database_import_jobs(id,status,tenant_id,app_id,source_upload_id) VALUES ('fresh','pending','tenant','fixture-app','upload')"); err != nil {
		t.Fatalf("API cannot enqueue intent: %v", err)
	}
	if err := runAs("fixture_old_api", `INSERT INTO public.fugue_meta VALUES ('unrelated','a',clock_timestamp());
	    UPDATE public.fugue_meta SET value='b' WHERE key='unrelated';`); err != nil {
		t.Fatalf("unrelated metadata was blocked: %v", err)
	}
	drain, err := os.ReadFile("app_database_import_rollout_drain.sql")
	if err != nil {
		t.Fatal(err)
	}
	mustExec(string(drain))
	mustExec(`INSERT INTO fugue_app_db_import_fence.rollout_drain_v1
VALUES (true, '123:1', clock_timestamp() + interval '5 minutes')`)
	mustExec(string(drain))
	checkDrainObservation, observeDrain, observePoll := testRolloutObserver(t, db, u)
	checkDrainObservation(true, false)
	mustExec(`UPDATE fugue_app_db_import_fence.rollout_drain_v1 SET expires_at=clock_timestamp()-interval '1 second'`)
	checkWorker(claimSQL, "fresh:sql:false", "fresh", "lease-1")
	checkWorker(claimSQL, "", "fresh", "second-lease")
	mustExec(`UPDATE fugue_app_db_import_fence.rollout_drain_v1 SET expires_at=clock_timestamp()+interval '5 minutes'`)
	checkDrainObservation(true, true)
	if _, err := adapter.Claim(ctx, "ready", "paused-lease"); !errors.Is(err, appdbimport.ErrUnclaimable) {
		t.Fatalf("claim during rollout drain: %v", err)
	}
	var readyStatus string
	var orphan bool
	if err := db.QueryRowContext(ctx, `SELECT status, EXISTS (SELECT FROM public.fugue_meta WHERE key='app-database-import/v1/attempt/ready')
FROM public.fugue_app_database_import_jobs WHERE id='ready'`).Scan(&readyStatus, &orphan); err != nil || readyStatus != "pending" || orphan {
		t.Fatalf("rejected claim left execution state behind: %q %v %v", readyStatus, orphan, err)
	}
	checkWorker(touchSQL, "true", "fresh", "lease-1", false)
	checkWorker(pendingSQL, "ready")
	if err := runAs("fixture_old_api", "INSERT INTO public.fugue_app_database_import_jobs(id,status,tenant_id,app_id,source_upload_id) VALUES ('ready-after-drain','pending','tenant','another-app','upload')"); err != nil {
		t.Fatal(err)
	}
	mustExec(`UPDATE fugue_app_db_import_fence.rollout_drain_v1 SET expires_at=clock_timestamp()-interval '1 second'`)
	checkDrainObservation(false, true)
	checkWorker(claimSQL, "ready-after-drain:sql:false", "ready-after-drain", "resumed-lease")
	checkWorker(completeSQL, "true", "ready-after-drain", "resumed-lease", "failed", "", "fixture completed before applying SQL")
	mustExec(`DELETE FROM public.fugue_app_database_import_jobs WHERE id='ready-after-drain'`)
	for _, query := range []string{
		"UPDATE public.fugue_app_database_import_jobs SET status='running' WHERE id='fresh'",
		"UPDATE public.fugue_app_database_import_jobs SET result_message='legacy log' WHERE id='old'",
		"ALTER TABLE public.fugue_app_database_import_jobs DISABLE TRIGGER fugue_app_db_import_writer_v1",
		"ALTER TABLE public.fugue_meta DISABLE TRIGGER fugue_app_db_import_meta_v1",
		"TRUNCATE public.fugue_app_database_import_jobs",
		"TRUNCATE public.fugue_meta",
		"INSERT INTO public.fugue_app_database_import_jobs(id,status) VALUES ('stale','running')",
		"UPDATE public.fugue_meta SET value='api' WHERE key='app-database-import/v1/writer'",
		"DELETE FROM public.fugue_meta WHERE key='app-database-import/v1/writer'",
		"UPDATE public.fugue_meta SET value='stale' WHERE key='app-database-import/v1/attempt/fresh'",
		"DELETE FROM public.fugue_meta WHERE key='app-database-import/v1/attempt/fresh'",
		"UPDATE public.fugue_meta SET key='app-database-import/v1/attempt/forged' WHERE key='unrelated'",
	} {
		var rejected *pgconn.PgError
		err := runAs("fixture_old_api", query)
		if !errors.As(err, &rejected) || rejected.Code != "42501" {
			t.Fatalf("legacy execution was not fenced for %q: %v", query, err)
		}
	}
	if err := runAs("fixture_old_api", `INSERT INTO public.fugue_app_database_import_jobs
	    (id,status,tenant_id,app_id,source_upload_id) VALUES
	    ('race-1','pending','tenant','racing-app','upload'), ('race-2','pending','tenant','racing-app','upload'),
	    ('blocked-job','pending','tenant','blocked-app','upload')`); err != nil {
		t.Fatal(err)
	}
	checkWorker(claimSQL, "", "blocked-job", "blocked-lease")
	var blocked string
	if err := db.QueryRowContext(ctx, "SELECT status FROM public.fugue_app_database_import_jobs WHERE id='blocked-job'").Scan(&blocked); err != nil || blocked != "failed" {
		t.Fatalf("exclusive lifecycle operation did not fail the pending import: %q %v", blocked, err)
	}
	type claimResult struct {
		id, claim string
		err       error
	}
	start := make(chan struct{})
	results := make(chan claimResult, 2)
	for _, id := range []string{"race-1", "race-2"} {
		go func(id string) {
			<-start
			var claim string
			err := worker.QueryRowContext(ctx, claimSQL, id, id+"-lease").Scan(&claim)
			results <- claimResult{id, claim, err}
		}(id)
	}
	close(start)
	wins := 0
	for range 2 {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.claim != "" {
			if result.claim != result.id+":sql:false" {
				t.Fatalf("wrong claim: %v", result)
			}
			wins++
			checkWorker(archiveSQL, "dump.sql:select 1", result.id, result.id+"-lease", 16)
		} else {
			checkWorker(archiveSQL, "", result.id, result.id+"-lease", 16)
		}
	}
	if wins != 1 {
		t.Fatalf("concurrent claims for the same app: %d winners", wins)
	}
	checkWorker(archiveSQL, "dump.sql:select 1", "fresh", "lease-1", 16)
	checkWorker(connectionSQL, "owned:tenant:stable-rw:owned:fixture:owned-password", "fresh", "lease-1")
	checkWorker(connectionSQL, "", "fresh", "wrong-lease")
	checkWorker(connectionSQL, "", "ready", "lease-1")
	mustExec(`INSERT INTO public.fugue_service_bindings (id,tenant_id,app_id,service_id,created_at)
	    VALUES ('mismatched-binding','tenant','fixture-app','cross-tenant',now()-interval '2 minutes')`)
	checkWorker(connectionSQL, "", "fresh", "lease-1")
	mustExec(`DELETE FROM public.fugue_service_bindings WHERE id='mismatched-binding';
	    UPDATE public.fugue_backing_services SET status='deleted' WHERE id='owned'`)
	checkWorker(connectionSQL, "shared:tenant:shared-rw:shared:fixture:shared-password", "fresh", "lease-1")
	mustExec(`UPDATE public.fugue_backing_services SET status='active' WHERE id='owned';
	    INSERT INTO public.fugue_operations VALUES('fixture-app','database-resize','waiting-agent')`)
	checkWorker(connectionSQL, "", "fresh", "lease-1")
	mustExec(`DELETE FROM public.fugue_operations WHERE app_id='fixture-app'`)
	checkWorker(archiveSQL, "", "fresh", "wrong-lease", 16)
	checkWorker(archiveSQL, "", "old", "lease-1", 16)
	checkWorker(archiveSQL, "", "fresh", "lease-1", 7)
	checkWorker(touchSQL, "false", "fresh", "wrong-lease", false)
	checkWorker(touchSQL, "true", "fresh", "lease-1", false)
	mustExec("UPDATE public.fugue_tenants SET status='access-held' WHERE id='tenant'")
	checkWorker(archiveSQL, "", "fresh", "lease-1", 16)
	checkWorker(connectionSQL, "", "fresh", "lease-1")
	checkWorker(touchSQL, "false", "fresh", "lease-1", true)
	mustExec("UPDATE public.fugue_tenants SET status='active' WHERE id='tenant'")
	if err := runAs("fugue_app_db_import_definer", `UPDATE public.fugue_meta SET updated_at=clock_timestamp()-interval '61 seconds'
	    WHERE key='app-database-import/v1/attempt/fresh'`); err != nil {
		t.Fatal(err)
	}
	if err := adapter.Close(); err != nil {
		t.Fatal(err)
	}
	adapter, err = OpenPostgresExecutor(ctx, workerURL.String())
	if err != nil {
		t.Fatal(err)
	}
	defer adapter.Close()
	checkWorker(archiveSQL, "", "fresh", "lease-1", 16)
	checkWorker(connectionSQL, "", "fresh", "lease-1")
	checkWorker(touchSQL, "false", "fresh", "lease-1", false)
	checkWorker(touchSQL, "false", "fresh", "lease-1", true)
	if err := adapter.RecoverExpired(ctx, 5); err != nil {
		t.Fatalf("replacement worker could not recover the expired preparation: %v", err)
	}
	checkJob := func(id, wantStatus, wantError string, wantAttempt bool) {
		t.Helper()
		var status, message string
		var hasAttempt, hasLog bool
		if err := db.QueryRowContext(ctx, `SELECT status, error_message,
        EXISTS(SELECT FROM public.fugue_meta WHERE key='app-database-import/v1/attempt/'||j.id),
        EXISTS(SELECT FROM jsonb_array_elements(logs_json) AS entry WHERE entry->>'message'=j.error_message)
    FROM public.fugue_app_database_import_jobs j WHERE id=$1`, id).Scan(&status, &message, &hasAttempt, &hasLog); err != nil || status != wantStatus || message != wantError || hasAttempt != wantAttempt || hasLog != (wantError != "") {
			t.Fatalf("job %s = %q, %q, attempt=%v, log=%v, err=%v", id, status, message, hasAttempt, hasLog, err)
		}
	}
	checkJob("fresh", "pending", "", false)
	checkWorker(claimSQL, "fresh:sql:false", "fresh", "recovered-lease")
	checkWorker(touchSQL, "false", "fresh", "lease-1", false)
	checkWorker(archiveSQL, "", "fresh", "lease-1", 16)
	checkWorker(archiveSQL, "dump.sql:select 1", "fresh", "recovered-lease", 16)
	checkWorker(touchSQL, "true", "fresh", "recovered-lease", true)
	checkWorker(connectionSQL, "", "fresh", "recovered-lease")
	checkWorker(touchSQL, "false", "fresh", "recovered-lease", true)
	checkWorker(touchSQL, "true", "fresh", "recovered-lease", false)
	checkWorker(archiveSQL, "", "fresh", "recovered-lease", 16)
	if err := runAs("fixture_old_api", `INSERT INTO public.fugue_app_database_import_jobs
	    (id,status,tenant_id,app_id,source_upload_id) VALUES ('queued','pending','tenant','fixture-app','upload')`); err != nil {
		t.Fatal(err)
	}
	if err := runAs("fugue_app_db_import_definer", `UPDATE public.fugue_meta SET updated_at=clock_timestamp()-interval '61 seconds'
	    WHERE key='app-database-import/v1/attempt/fresh'`); err != nil {
		t.Fatal(err)
	}
	checkWorker(recoverSQL, "1")
	checkWorker(recoverSQL, "0")
	checkJob("fresh", "failed", "database import outcome is unknown after SQL execution began; inspect the target database before submitting another import", false)
	checkJob("queued", "failed", "queued database import did not run because an earlier import's outcome is unknown; inspect the target database before submitting another import", false)
	checkJob("ready", "pending", "", false)
	checkWorker(claimSQL, "", "queued", "unsafe-retry")
	checkWorker(touchSQL, "false", "fresh", "recovered-lease", false)

	if err := runAs("fixture_old_api", `INSERT INTO public.fugue_app_database_import_jobs
	    (id,status,tenant_id,app_id,source_upload_id) VALUES ('prepare-error','pending','tenant','fixture-app','upload'),
	    ('success','pending','tenant','fixture-app','upload'),('execute-error','pending','tenant','fixture-app','upload'),
	    ('queue-after-error','pending','tenant','fixture-app','upload')`); err != nil {
		t.Fatal(err)
	}
	checkWorker(claimSQL, "prepare-error:sql:false", "prepare-error", "prepare-lease")
	checkWorker(completeSQL, "false", "prepare-error", "prepare-lease", "completed", "not executed", "")
	checkWorker(completeSQL, "true", "prepare-error", "prepare-lease", "failed", "", "could not prepare")
	checkJob("prepare-error", "failed", "could not prepare", false)
	checkJob("success", "pending", "", false)
	checkWorker(claimSQL, "success:sql:false", "success", "success-lease")
	checkWorker(appendSQL, "false", "success", "wrong-lease", "stale log")
	checkWorker(appendSQL, "true", "success", "success-lease", "starting")
	checkWorker(touchSQL, "true", "success", "success-lease", true)
	checkWorker(completeSQL, "false", "success", "wrong-lease", "completed", "stale result", "")
	checkWorker(completeSQL, "true", "success", "success-lease", "completed", "client reported success", "")
	checkWorker(completeSQL, "false", "success", "success-lease", "completed", "duplicate", "")
	checkWorker(appendSQL, "false", "success", "success-lease", "late log")
	checkJob("success", "completed", "", false)
	var result, messages string
	if err := db.QueryRowContext(ctx, `SELECT result_message,
	    (SELECT string_agg(entry->>'message', ',' ORDER BY n) FROM jsonb_array_elements(logs_json) WITH ORDINALITY AS l(entry,n))
	    FROM public.fugue_app_database_import_jobs WHERE id='success'`).Scan(&result, &messages); err != nil || result != "client reported success" || messages != "starting,database import completed" {
		t.Fatalf("unexpected successful result/logs: %q %q %v", result, messages, err)
	}
	checkWorker(claimSQL, "execute-error:sql:false", "execute-error", "execute-lease")
	checkWorker(touchSQL, "true", "execute-error", "execute-lease", true)
	checkWorker(completeSQL, "true", "execute-error", "execute-lease", "failed", "", "client exited with error")
	checkJob("execute-error", "failed", "database import outcome is unknown after SQL execution began; inspect the target database before submitting another import", false)
	checkJob("queue-after-error", "failed", "queued database import did not run because an earlier import's outcome is unknown; inspect the target database before submitting another import", false)
	if err := db.QueryRowContext(ctx, `SELECT logs_json->0->>'message' FROM public.fugue_app_database_import_jobs
	    WHERE id='execute-error'`).Scan(&messages); err != nil || messages != "client exited with error" {
		t.Fatalf("ambiguous failure lost the client diagnostic: %q %v", messages, err)
	}
	if err := runAs("fixture_old_api", `INSERT INTO public.fugue_app_database_import_jobs
	    (id,status,tenant_id,app_id,source_upload_id) VALUES ('adapter-job','pending','tenant','fixture-app','upload')`); err != nil {
		t.Fatal(err)
	}
	if job, err := adapter.Claim(ctx, "adapter-job", "adapter-lease"); err != nil || job.ID != "adapter-job" || job.Format != "sql" || job.Clean {
		t.Fatalf("adapter claim mismatch: %q %q %v %v", job.ID, job.Format, job.Clean, err)
	}
	if _, err := adapter.Claim(ctx, "adapter-job", "duplicate"); !errors.Is(err, appdbimport.ErrUnclaimable) {
		t.Fatalf("adapter did not recognize a lost claim: %v", err)
	}
	if archive, err := adapter.ReadArchive(ctx, "adapter-job", "adapter-lease", 16); err != nil || archive.Filename != "dump.sql" || string(archive.Bytes) != "select 1" {
		t.Fatal("adapter did not read the claimed archive")
	}
	if connection, err := adapter.ReadConnection(ctx, "adapter-job", "adapter-lease"); err != nil || connection.ServiceID != "owned" || connection.Host != "stable-rw.fg-tenant.svc.cluster.local" || connection.Database != "owned" {
		t.Fatal("adapter did not resolve the claimed database binding")
	}
	if err := adapter.AppendLog(ctx, "adapter-job", "adapter-lease", "adapter starting"); err != nil {
		t.Fatal(err)
	}
	if err := adapter.BeginEffect(ctx, "adapter-job", "adapter-lease"); err != nil {
		t.Fatal(err)
	}
	if err := adapter.Renew(ctx, "adapter-job", "adapter-lease"); err != nil {
		t.Fatal(err)
	}
	if err := adapter.Complete(ctx, "adapter-job", "adapter-lease", "completed", "adapter done", ""); err != nil {
		t.Fatal(err)
	}
	checkJob("adapter-job", "completed", "", false)
	testNativeImportReleaseGate(t, db, u, adapter, observeDrain, observePoll)
	var denied *pgconn.PgError
	if err := runAs("fugue_app_db_import_definer", "UPDATE public.fugue_meta SET value='api' WHERE key='app-database-import/v1/writer'"); !errors.As(err, &denied) || denied.Code != "42501" {
		t.Fatalf("worker was allowed to reset ownership: %v", err)
	}
	mustExec("ALTER TABLE public.fugue_meta DISABLE TRIGGER fugue_app_db_import_meta_v1")
	if err := activate(); err == nil || !strings.Contains(err.Error(), "without its metadata fence") {
		t.Fatalf("activation retry accepted a missing metadata fence: %v", err)
	}
	mustExec("ALTER TABLE public.fugue_meta ENABLE ALWAYS TRIGGER fugue_app_db_import_meta_v1")
	mustExec("ALTER TABLE public.fugue_app_database_import_jobs DISABLE TRIGGER fugue_app_db_import_writer_v1")
	if err := activate(); err == nil || !strings.Contains(err.Error(), "without its write fence") {
		t.Fatalf("activation retry accepted a missing live fence: %v", err)
	}
	if !readOwner().Equal(first) {
		t.Fatal("invalid fence silently restored API ownership")
	}
}

func testNativeImportReleaseGate(t *testing.T, db *sql.DB, address *url.URL, worker *PostgresExecutor,
	observe func() (productioncontrol.DatabaseImportObservation, error),
	observePoll func() (productioncontrol.DatabaseImportObservation, productioncontrol.DatabaseImportPoll, error)) {
	t.Helper()
	ctx := t.Context()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	reject := func(err error, code string) {
		t.Helper()
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != code {
			t.Fatalf("expected SQLSTATE %s, got %v", code, err)
		}
	}
	if err := productioncontrol.ApplySchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := providergate.ApplyDatabaseImportReleaseSchema(ctx, db); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := observe(); err == nil {
		t.Fatal("observer accepted a projection it could not read")
	}
	exec(`GRANT EXECUTE ON FUNCTION fugue_app_db_import_fence.native_import_release_observation_v1() TO fixture_import_observer`)
	exec(`GRANT EXECUTE ON FUNCTION fugue_app_db_import_fence.native_import_poll_observation_v1() TO fixture_import_observer`)
	assertObservation := func(native bool, pending string, running bool) {
		t.Helper()
		report, err := observe()
		if err != nil || report.NativeGate != native || report.PendingIntent != pending || report.ClaimsPaused != (pending != "") ||
			report.HasRunning != running || report.ExecutionEvidence {
			t.Fatalf("unexpected native drain observation: %+v, %v", report, err)
		}
	}
	assertObservation(false, "", true)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	scope := productioncontrol.Scope{ClusterID: "cluster-a", ResourceID: "kubernetes/workloads/deployment/import-fixture"}
	trusted := productioncontrol.Approvers{"owner-a": {ClusterID: scope.ClusterID, PublicKey: pub}}
	intake, err := productioncontrol.NewJournal(db, trusted)
	if err != nil {
		t.Fatal(err)
	}
	connect := func(role string) (*sql.DB, *productioncontrol.Journal) {
		t.Helper()
		password := rand.Text()
		exec("CREATE ROLE " + role + " LOGIN NOINHERIT PASSWORD '" + password + "'")
		exec("GRANT USAGE ON SCHEMA fugue_control, fugue_app_db_import_fence TO " + role)
		exec("GRANT SELECT ON ALL TABLES IN SCHEMA fugue_control TO " + role)
		exec("GRANT EXECUTE ON FUNCTION fugue_app_db_import_fence.native_import_release_ready_v1(text,text), fugue_app_db_import_fence.native_import_release_drained_v1(text,text,text) TO " + role)
		endpoint := *address
		endpoint.User = url.UserPassword(role, password)
		reader, err := sql.Open("pgx", endpoint.String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { reader.Close() })
		journal, err := productioncontrol.NewJournal(reader, trusted)
		if err != nil {
			t.Fatal(err)
		}
		return reader, journal
	}
	dispatchDB, dispatch := connect("fixture_import_dispatch")
	launchDB, launch := connect("fixture_import_launch")
	_, settle := connect("fixture_import_settle")
	exec("GRANT INSERT ON fugue_control.execution_claims TO fixture_import_dispatch")
	exec("GRANT INSERT ON fugue_control.execution_launches TO fixture_import_launch")
	exec("GRANT INSERT ON fugue_control.execution_results TO fixture_import_settle")
	if err := dispatch.RequireDatabaseImportReleaseReady(ctx, scope); err == nil {
		t.Fatal("unfrozen gate provided release authority")
	}
	base := "sha256:" + strings.Repeat("a", 64)
	target := "sha256:" + strings.Repeat("b", 64)
	revoked := "sha256:" + strings.Repeat("c", 64)
	drained := "sha256:" + strings.Repeat("d", 64)
	exec(`INSERT INTO fugue_control.resource_baselines(cluster_id,resource_id,generation,verified_digest,evidence_digest,actor)
		VALUES ($1,$2,1,$3,$4,'fixture')`, scope.ClusterID, scope.ResourceID, base, revoked)
	freeze := `SELECT fugue_app_db_import_fence.freeze_native_import_release_v1($1,$2,$3,$4,
		'fixture_import_dispatch','fixture_import_launch','fixture_import_settle')`
	exec(`UPDATE fugue_app_db_import_fence.rollout_drain_v1 SET expires_at=clock_timestamp()+interval '1 minute'`)
	_, err = db.ExecContext(ctx, freeze, scope.ClusterID, scope.ResourceID, revoked, drained)
	reject(err, "55000")
	exec(`UPDATE fugue_app_db_import_fence.rollout_drain_v1 SET expires_at=clock_timestamp()-interval '1 minute'`)
	exec(freeze, scope.ClusterID, scope.ResourceID, revoked, drained)
	exec(freeze, scope.ClusterID, scope.ResourceID, revoked, drained)
	assertObservation(true, "", true)
	_, err = db.ExecContext(ctx, `DELETE FROM fugue_app_db_import_fence.rollout_drain_v1`)
	reject(err, "42501")
	_, err = db.ExecContext(ctx, `DELETE FROM fugue_app_db_import_fence.native_release_scope_v1`)
	reject(err, "42501")
	if err := dispatch.RequireDatabaseImportReleaseReady(ctx, scope); err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"fixture":"exact artifact and predecessor"}`)
	intent, err := productioncontrol.NewIntent(scope.ClusterID, scope.ResourceID, "fixture-request",
		productioncontrol.ComponentRelease, 1, base, target, base, payload)
	if err != nil {
		t.Fatal(err)
	}
	record, err := intake.RecordIntent(ctx, "fixture", intent, payload)
	if err != nil {
		t.Fatal(err)
	}
	approval, err := productioncontrol.SignApproval(intent, "owner-a", key, time.Now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	approved, err := intake.RecordApproval(ctx, approval)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := intake.ReserveExecution(ctx, "wrong-login", record.Digest, approved.Digest); err == nil {
		t.Fatal("unbound login reserved the queue")
	}
	claim, created, err := dispatch.ReserveExecution(ctx, "fixture", record.Digest, approved.Digest)
	if err != nil || !created {
		t.Fatalf("claim=%+v created=%t err=%v", claim, created, err)
	}
	assertObservation(true, claim.IntentDigest, true)
	if recorded, created, err := dispatch.ReserveExecution(ctx, "fixture", record.Digest, approved.Digest); err != nil || created || recorded != claim {
		t.Fatalf("duplicate claim changed the gate: %+v %t %v", recorded, created, err)
	}
	if _, err := worker.Claim(ctx, "ready", "during-native-drain"); !errors.Is(err, appdbimport.ErrUnclaimable) {
		t.Fatalf("worker claimed through native drain: %v", err)
	}
	if started, err := launch.ReserveReleaseLaunch(ctx, "fixture", intent, payload, claim.Fence); err == nil || started {
		t.Fatal("in-flight import allowed release launch")
	}
	var running string
	if err := db.QueryRowContext(ctx, `SELECT id FROM public.fugue_app_database_import_jobs WHERE status='running'`).Scan(&running); err != nil {
		t.Fatal(err)
	}
	if err := worker.Complete(ctx, running, running+"-lease", "failed", "", "fixture finished draining"); err != nil {
		t.Fatalf("in-flight worker could not complete while claims were paused: %v", err)
	}
	if err := dispatch.WaitDatabaseImportReleaseDrained(ctx, claim); err != nil {
		t.Fatal(err)
	}
	assertObservation(true, claim.IntentDigest, false)
	if _, poll, err := observePoll(); err != nil || poll != (productioncontrol.DatabaseImportPoll{}) {
		t.Fatalf("an intent with no poll returned evidence: %+v, %v", poll, err)
	}
	assertPoll := func() {
		t.Helper()
		if _, err := worker.ListPending(ctx, 5); err != nil {
			t.Fatalf("native pause broke the existing Worker polling protocol: %v", err)
		}
		var peer string
		if err := worker.db.QueryRowContext(ctx, "SELECT host(inet_client_addr())").Scan(&peer); err != nil {
			t.Fatalf("read the PostgreSQL fixture's Worker TCP peer: %v", err)
		}
		queue, poll, err := observePoll()
		if err != nil || poll.IntentDigest != claim.IntentDigest || poll.ClientIP != peer ||
			poll.PolledAt.IsZero() || poll.PolledAt.After(queue.ObservedAt) {
			t.Fatalf("poll did not identify its PostgreSQL intent and TCP client: %+v, %v", poll, err)
		}
	}
	_, err = worker.db.ExecContext(ctx, "SELECT fugue_app_db_import_fence.record_native_import_poll_v1()")
	reject(err, "42501")
	_, err = worker.db.ExecContext(ctx, "DELETE FROM fugue_app_db_import_fence.native_release_poll_v1")
	reject(err, "42501")
	if started, err := launch.ReserveReleaseLaunch(ctx, "fixture", intent, payload, claim.Fence); err != nil || !started {
		t.Fatalf("drained release did not reserve its single launch: %t %v", started, err)
	}
	if started, err := launch.ReserveReleaseLaunch(ctx, "fixture", intent, payload, claim.Fence); err != nil || started {
		t.Fatalf("launch replay changed the permit: %t %v", started, err)
	}
	exec(`ALTER TABLE public.fugue_app_database_import_jobs DISABLE TRIGGER fugue_native_import_claim`)
	if err := dispatch.RequireDatabaseImportReleaseReady(ctx, scope); err == nil {
		t.Fatal("disabled provider gate passed launch verification")
	}
	if _, err := observe(); err == nil {
		t.Fatal("disabled provider gate passed read-only observation")
	}
	exec(`ALTER TABLE public.fugue_app_database_import_jobs ENABLE ALWAYS TRIGGER fugue_native_import_claim`)
	resultSQL := `INSERT INTO fugue_control.execution_results(intent_digest,outcome,generation,verified_digest,evidence_digest,actor)
		VALUES ($1,'restored',2,$2,$3,'fixture')`
	_, err = dispatchDB.ExecContext(ctx, resultSQL, record.Digest, base, drained)
	reject(err, "42501")
	if err := dispatchDB.Close(); err != nil {
		t.Fatal(err)
	}
	if err := launchDB.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Claim(ctx, "ready", "after-guardian-disconnection"); !errors.Is(err, appdbimport.ErrUnclaimable) {
		t.Fatalf("disconnected Guardian reopened claims: %v", err)
	}
	assertObservation(true, claim.IntentDigest, false)
	evidence := &importReleaseEvidence{digest: drained}
	execution, err := productioncontrol.NewExecutionJournal(settle, evidence)
	if err != nil {
		t.Fatal(err)
	}
	result := productioncontrol.ExecutionResult{Outcome: productioncontrol.Restored,
		Verified: productioncontrol.Version{Generation: 2, Digest: base}, EvidenceDigest: drained}
	if created, err := execution.CompleteExecution(ctx, "fixture", claim, result); err == nil || created {
		t.Fatal("release settled without independent closure evidence")
	}
	evidence.verified = true
	if created, err := execution.CompleteExecution(ctx, "fixture", claim, result); err == nil || created {
		t.Fatal("terminal settlement accepted a release without a recent poll on the primary")
	}
	assertPoll()
	exec("UPDATE fugue_app_db_import_fence.native_release_poll_v1 SET polled_at=clock_timestamp()-interval '21 seconds'")
	if created, err := execution.CompleteExecution(ctx, "fixture", claim, result); err == nil || created {
		t.Fatal("terminal settlement accepted an expired poll")
	}
	assertPoll()
	if created, err := execution.CompleteExecution(ctx, "fixture", claim, result); err != nil || !created {
		t.Fatalf("verified rollback did not settle: %t %v", created, err)
	}
	if created, err := execution.CompleteExecution(ctx, "fixture", claim, result); err != nil || created {
		t.Fatalf("duplicate terminal observation changed the result: %t %v", created, err)
	}
	assertObservation(true, "", false)
	if _, poll, err := observePoll(); err != nil || poll != (productioncontrol.DatabaseImportPoll{}) {
		t.Fatalf("a closed intent retained live poll evidence: %+v, %v", poll, err)
	}
	if _, err := worker.Claim(ctx, "ready", "after-verified-restore"); err != nil {
		t.Fatalf("worker did not resume after journal closure: %v", err)
	}
}

type importReleaseEvidence struct {
	digest   string
	verified bool
}

func (*importReleaseEvidence) VerifyBaseline(context.Context, productioncontrol.Baseline) error {
	return errors.New("fixture does not anchor baselines")
}

func (e *importReleaseEvidence) VerifyTerminal(_ context.Context, _ productioncontrol.Claim, _ productioncontrol.Intent, result productioncontrol.ExecutionResult) error {
	if !e.verified || result.EvidenceDigest != e.digest {
		return errors.New("fixture did not verify release closure")
	}
	return nil
}

func testRolloutObserver(t *testing.T, db *sql.DB, address *url.URL) (func(bool, bool),
	func() (productioncontrol.DatabaseImportObservation, error),
	func() (productioncontrol.DatabaseImportObservation, productioncontrol.DatabaseImportPoll, error)) {
	t.Helper()
	ctx := t.Context()
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	projection, err := os.ReadFile("app_database_import_rollout_observation.sql")
	if err != nil {
		t.Fatal(err)
	}
	exec(string(projection))
	exec(string(projection))
	password := rand.Text()
	exec(`CREATE ROLE fixture_import_observer LOGIN NOINHERIT PASSWORD '` + password + `';
		REVOKE CREATE ON SCHEMA public FROM PUBLIC;
		GRANT USAGE ON SCHEMA fugue_app_db_import_fence TO fixture_import_observer;
		GRANT SELECT ON fugue_app_db_import_fence.rollout_observation_v1 TO fixture_import_observer;
		GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO fixture_import_observer`)
	t.Cleanup(func() {
		cleanup, err := sql.Open("pgx", address.String())
		if err != nil {
			t.Error(err)
			return
		}
		defer cleanup.Close()
		if _, err := cleanup.Exec(`DROP OWNED BY fixture_import_observer; DROP ROLE fixture_import_observer`); err != nil {
			t.Error(err)
		}
	})
	var p productioncontrol.DatabaseImportObserver
	if err := db.QueryRowContext(ctx, `SELECT system_identifier::text,current_database() FROM pg_control_system()`).Scan(&p.SystemID, &p.Database); err != nil {
		t.Fatal(err)
	}
	p.Role = "fixture_import_observer"
	readerURL := *address
	readerURL.User = url.UserPassword(p.Role, password)
	reader, err := sql.Open("pgx", readerURL.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reader.Close() })
	if _, err := p.Observe(ctx, db); err == nil {
		t.Fatal("administrator passed the dedicated observer check")
	}
	wrong := p
	wrong.SystemID = "1"
	if _, err := wrong.Observe(ctx, reader); err == nil {
		t.Fatal("a different PostgreSQL system passed")
	}
	exec(`GRANT SELECT (key) ON public.fugue_meta TO fixture_import_observer`)
	if _, err := p.Observe(ctx, reader); err == nil {
		t.Fatal("reader with raw metadata access passed")
	}
	exec(`REVOKE SELECT (key) ON public.fugue_meta FROM fixture_import_observer`)
	exec(`ALTER TABLE public.fugue_app_database_import_jobs DISABLE TRIGGER fugue_app_db_import_rollout_drain_v1`)
	if _, err := p.Observe(ctx, reader); err == nil {
		t.Fatal("a disabled claim drain fence passed")
	}
	exec(`ALTER TABLE public.fugue_app_database_import_jobs ENABLE ALWAYS TRIGGER fugue_app_db_import_rollout_drain_v1`)
	observe := func() (productioncontrol.DatabaseImportObservation, error) { return p.Observe(ctx, reader) }
	return func(paused, running bool) {
			t.Helper()
			report, err := observe()
			if err != nil || report.ClaimsPaused != paused || report.HasRunning != running ||
				report.DrainRelease != "123:1" || report.ExecutionEvidence {
				t.Fatalf("unexpected database import observation: %+v, %v", report, err)
			}
			if err := report.RequireDrained("123:1", time.Minute); (err == nil) != (paused && !running) {
				t.Fatalf("unexpected drain admission result: %v", err)
			}
			if report.RequireDrained("123:2", time.Minute) == nil || report.RequireDrained("123:1", 10*time.Minute) == nil {
				t.Fatal("a different release or an insufficient drain window passed the rollout check")
			}
		}, observe, func() (productioncontrol.DatabaseImportObservation, productioncontrol.DatabaseImportPoll, error) {
			return p.ObservePoll(ctx, reader)
		}
}
