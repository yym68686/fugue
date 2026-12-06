package schemamigrate

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testpostgres"
)

func TestWorkspaceMaintenanceQueueStandbyFencesClaimsAndRetries(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	const owner = "storage-maintenance-writer/v1"
	exec("INSERT INTO public.fugue_meta(key,value) VALUES($1,'api')", owner)
	// Exercise SECURITY DEFINER under a normal, non-superuser migrator login.
	// Drop only the inert schema in this isolated cloned test database.
	exec("DROP SCHEMA fugue_workspace_maintenance CASCADE")
	migratorRole := fmt.Sprintf("workspace_queue_migrator_%d", time.Now().UnixNano())
	const fixturePassword = "isolated-test-only"
	exec("CREATE ROLE " + migratorRole + " LOGIN PASSWORD '" + fixturePassword + "'")
	var databaseName string
	if err := db.QueryRowContext(ctx, "SELECT quote_ident(current_database())").Scan(&databaseName); err != nil {
		t.Fatal(err)
	}
	exec("GRANT CREATE ON DATABASE " + databaseName + " TO " + migratorRole)
	exec("GRANT SELECT ON public.fugue_meta TO " + migratorRole)
	exec("GRANT SELECT, INSERT, UPDATE ON public.fugue_storage_maintenance_jobs TO " + migratorRole)
	migratorDSN, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	migratorDSN.User = url.UserPassword(migratorRole, fixturePassword)
	t.Cleanup(func() {
		// Database cleanup owns the cloned schema. Clear this role's objects
		// and grants first, then remove the cluster-level test fixture role.
		admin, openErr := sql.Open("pgx", dsn)
		if openErr != nil {
			t.Error(openErr)
			return
		}
		defer admin.Close()
		if _, cleanupErr := admin.Exec("DROP OWNED BY " + migratorRole); cleanupErr != nil {
			t.Error(cleanupErr)
			return
		}
		if _, cleanupErr := admin.Exec("DROP ROLE " + migratorRole); cleanupErr != nil {
			t.Error(cleanupErr)
		}
	})
	for range 2 {
		if err := MigrateWorkspaceMaintenanceQueue(ctx, migratorDSN.String()); err != nil {
			t.Fatal(err)
		}
	}
	const preview, backup, next = "storage_job_1_aaaaaaaaaaaa", "storage_job_1_bbbbbbbbbbbb", "storage_job_1_cccccccccccc"
	seed := func(id, kind string, execute bool) {
		t.Helper()
		exec(`INSERT INTO public.fugue_storage_maintenance_jobs(id,kind,scope_id,status,updated_at,body)
			VALUES($1::text,$2::text,'','queued',now(),
			       jsonb_build_object('id',$1::text,'kind',$2::text,'status','queued','execute',$3::boolean,
			                         'created_at',now(),'updated_at',now(),'attempts',0))`, id, kind, execute)
	}
	seed(preview, "transfer-expiry", false)
	seed(backup, "backup-cleanup", true)
	role := fmt.Sprintf("workspace_queue_fixture_%d", time.Now().UnixNano())
	exec("CREATE ROLE " + role)
	t.Cleanup(func() {
		cleanup, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Error(err)
			return
		}
		defer cleanup.Close()
		if _, err = cleanup.Exec("DROP OWNED BY " + role); err == nil {
			_, err = cleanup.Exec("DROP ROLE " + role)
		}
		if err != nil {
			t.Error(err)
		}
	})
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	const claimSQL = "SELECT fugue_workspace_maintenance.next_transfer_expiry_v1($1)"
	if _, err = conn.ExecContext(ctx, "SET ROLE "+role); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	if err := conn.QueryRowContext(ctx, claimSQL, next).Scan(&raw); err == nil {
		t.Fatal("unprovisioned role unexpectedly called the worker queue")
	}
	exec("GRANT USAGE ON SCHEMA fugue_workspace_maintenance TO " + role)
	exec(`GRANT EXECUTE ON FUNCTION fugue_workspace_maintenance.owner_v1(),
		fugue_workspace_maintenance.next_transfer_expiry_v1(text),
		fugue_workspace_maintenance.finish_transfer_expiry_v1(text,timestamptz,uuid,text,text,jsonb) TO ` + role)
	if err := conn.QueryRowContext(ctx, "SELECT body FROM public.fugue_storage_maintenance_jobs LIMIT 1").Scan(&raw); err == nil {
		t.Fatal("narrow worker has direct queue-table access")
	}
	lock, unlock := "SELECT pg_advisory_lock(hashtextextended('fugue-storage-maintenance-v1',0))",
		"SELECT pg_advisory_unlock(hashtextextended('fugue-storage-maintenance-v1',0))"
	for _, query := range []string{lock, unlock} {
		if err := conn.QueryRowContext(ctx, claimSQL, next).Scan(&raw); err != nil || raw != nil {
			t.Fatalf("API-owned claim unexpectedly admitted: %s, %v", raw, err)
		}
		if _, err = conn.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	// Model the future transfer only in this isolated database.
	exec("UPDATE public.fugue_meta SET value='worker' WHERE key=$1", owner)
	type claimResult struct {
		model.StorageMaintenanceJob `json:"job"`
		Token                       string `json:"claim_token"`
	}
	claim := func() claimResult {
		t.Helper()
		var job claimResult
		if err := conn.QueryRowContext(ctx, claimSQL, next).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		if len(raw) > 0 {
			if strings.Contains(string(raw), "_workspace_claim") {
				t.Fatal("claim leaked internal session metadata")
			}
			if err := json.Unmarshal(raw, &job); err != nil {
				t.Fatal(err)
			}
			if job.Token == "" {
				t.Fatal("claim did not carry a completion token")
			}
		}
		return job
	}
	if job := claim(); job.ID != "" {
		t.Fatal("worker without the election claimed a job")
	}
	failClosed, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer failClosed.Rollback()
	if _, err = failClosed.ExecContext(ctx, lock); err != nil {
		t.Fatal(err)
	}
	if err = failClosed.QueryRowContext(ctx, claimSQL, next).Scan(&raw); err != nil || raw != nil {
		t.Fatalf("stale-snapshot transaction unexpectedly admitted: %s, %v", raw, err)
	}
	if _, err = failClosed.ExecContext(ctx, unlock); err != nil {
		t.Fatal(err)
	}
	if err = failClosed.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.ExecContext(ctx, lock); err != nil {
		t.Fatal(err)
	}
	job := claim()
	if job.ID != preview || job.Execute || job.Attempts != 1 || job.RetryAt == nil {
		t.Fatalf("first claim changed the foreground request: %+v", job)
	}
	finish := func(id string, version time.Time, token, status, message string) bool {
		t.Helper()
		var accepted bool
		err := conn.QueryRowContext(ctx, "SELECT fugue_workspace_maintenance.finish_transfer_expiry_v1($1,$2,$3,$4,$5,NULL)", id, version, token, status, message).Scan(&accepted)
		if err != nil {
			t.Fatal(err)
		}
		return accepted
	}
	if finish(job.ID, job.UpdatedAt.Add(-time.Microsecond), job.Token, "succeeded", "") ||
		finish(job.ID, job.UpdatedAt, "00000000-0000-0000-0000-000000000000", "succeeded", "") ||
		finish(backup, job.UpdatedAt, job.Token, "succeeded", "") ||
		!finish(job.ID, job.UpdatedAt, job.Token, "retrying", "provider unavailable") {
		t.Fatal("retry did not honor the exact claim or crossed the workspace boundary")
	}
	if got := claim(); got.ID != "" {
		t.Fatal("replacement ignored a live retry deadline")
	}
	expire := func() {
		t.Helper()
		exec(`UPDATE public.fugue_storage_maintenance_jobs
			SET body=jsonb_set(body,'{retry_at}',to_jsonb(now()-interval '1 second'))
			WHERE id=$1`, preview)
	}
	expire()
	inFlight := claim()
	if inFlight.ID != preview || inFlight.Attempts != 2 || inFlight.Execute {
		t.Fatalf("worker did not reclaim the original preview: %+v", inFlight)
	}
	var lostPID int
	if err := conn.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&lostPID); err != nil {
		t.Fatal(err)
	}
	var ended bool
	if err := db.QueryRowContext(ctx, "SELECT pg_terminate_backend($1,5000)", lostPID).Scan(&ended); err != nil || !ended {
		t.Fatalf("failed to terminate the claimed session: %v, %v", ended, err)
	}
	if err := conn.QueryRowContext(ctx, claimSQL, next).Scan(&raw); err == nil {
		t.Fatal("terminated session appeared usable")
	}
	replacementDB, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer replacementDB.Close()
	conn, err = replacementDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, "SET ROLE "+role); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.ExecContext(ctx, lock); err != nil {
		t.Fatal(err)
	}
	if finish(inFlight.ID, inFlight.UpdatedAt, inFlight.Token, "succeeded", "") {
		t.Fatal("replacement completed a claim made by the terminated session")
	}
	if got := claim(); got.ID != "" {
		t.Fatal("new session bypassed the persisted running lease")
	}
	expire()
	resumed := claim()
	if resumed.ID != preview || resumed.Attempts != 3 || resumed.Execute {
		t.Fatalf("replacement did not resume the same persisted preview: %+v", resumed)
	}
	if _, err = conn.ExecContext(ctx, unlock); err != nil {
		t.Fatal(err)
	}
	if finish(resumed.ID, resumed.UpdatedAt, resumed.Token, "succeeded", "") {
		t.Fatal("completion did not require the election")
	}
	if _, err = conn.ExecContext(ctx, lock); err != nil {
		t.Fatal(err)
	}
	if !finish(resumed.ID, resumed.UpdatedAt, resumed.Token, "succeeded", "") {
		t.Fatal("exact claim could not finish")
	}
	periodic := claim()
	if periodic.ID != next || !periodic.Execute {
		t.Fatalf("completed preview suppressed the periodic execution: %+v", periodic)
	}
	// Simulate a fenced handback while the replacement is not holding the lock.
	if _, err = conn.ExecContext(ctx, unlock); err != nil {
		t.Fatal(err)
	}
	exec("UPDATE public.fugue_meta SET value='api' WHERE key=$1", owner)
	if _, err = conn.ExecContext(ctx, lock); err != nil {
		t.Fatal(err)
	}
	if finish(periodic.ID, periodic.UpdatedAt, periodic.Token, "succeeded", "") || claim().ID != "" {
		t.Fatal("former worker could still mutate the queue after handback")
	}
	if _, err = conn.ExecContext(ctx, unlock); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := db.QueryRowContext(ctx, "SELECT status FROM public.fugue_storage_maintenance_jobs WHERE id=$1", backup).Scan(&status); err != nil || status != "queued" {
		t.Fatalf("backup queue changed: %q, %v", status, err)
	}
	// The migration cannot silently adopt unrecognized runtime grants.
	if err := MigrateWorkspaceMaintenanceQueue(ctx, migratorDSN.String()); err == nil || !strings.Contains(err.Error(), "unexpected workspace maintenance standby objects or privileges") {
		t.Fatalf("expected an ACL refusal, got %v", err)
	}
}
