package productioncontrol

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"fugue/internal/testpostgres"
	"github.com/jackc/pgx/v5"
)

const backupObserverPod = "9efefa77-67f6-4c1b-acb2-fdbd050e11c7"

func TestBackupExecutionProgress(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	epoch, started, scan := now.Add(-time.Hour), now.Add(-time.Minute), now.Add(-time.Second)
	pod := backupObserverPod
	observation := BackupExecutionObservation{
		Owner: "worker", WorkerScanCapable: true, ObservedAt: now,
		OwnerAt: &epoch, ScanAt: &scan, ScanPodUID: &pod,
	}
	if err := observation.RequireWorkerProgress(pod, started, started); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		edit func(*BackupExecutionObservation)
	}{
		{"API owner", func(o *BackupExecutionObservation) { o.Owner = "api" }},
		{"missing epoch", func(o *BackupExecutionObservation) { o.OwnerAt = nil }},
		{"missing capability", func(o *BackupExecutionObservation) { o.WorkerScanCapable = false }},
		{"missing scan identity", func(o *BackupExecutionObservation) { o.ScanPodUID = nil }},
		{"other Pod", func(o *BackupExecutionObservation) {
			other := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
			o.ScanPodUID = &other
		}},
		{"before transfer", func(o *BackupExecutionObservation) { o.OwnerAt = &now }},
		{"future scan", func(o *BackupExecutionObservation) {
			future := now.Add(time.Second)
			o.ScanAt = &future
		}},
		{"stale scan", func(o *BackupExecutionObservation) { o.ObservedAt = now.Add(3 * time.Minute) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := observation
			test.edit(&got)
			if got.RequireWorkerProgress(pod, started, started) == nil {
				t.Fatalf("accepted %+v", got)
			}
		})
	}
	if observation.RequireWorkerProgress(pod, scan, started) == nil ||
		observation.RequireWorkerProgress(pod, started, scan) == nil {
		t.Fatal("a scan must follow both container start and the comparison scan")
	}
}

func TestPostgresBackupExecutionObserver(t *testing.T) {
	address := testpostgres.Database(t, "")
	db, err := sql.Open("pgx", address)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	provider := BackupExecutionObserver{Role: fmt.Sprintf("fugue_backup_obs_%d", os.Getpid())}
	if err := db.QueryRowContext(ctx, `SELECT system_identifier::text,current_database() FROM pg_control_system()`).
		Scan(&provider.SystemID, &provider.Database); err != nil {
		t.Fatal(err)
	}
	role := pgx.Identifier{provider.Role}.Sanitize()
	queueOwner := fmt.Sprintf("fugue_fixture_queue_owner_%d", os.Getpid())
	queueRole := pgx.Identifier{queueOwner}.Sanitize()
	exec("CREATE ROLE " + role + " LOGIN PASSWORD 'fixture-observer'; CREATE ROLE " + queueRole + " NOLOGIN")
	defer func() {
		if _, err := db.Exec("DROP OWNED BY " + role + "; DROP ROLE " + role +
			"; REASSIGN OWNED BY " + queueRole + " TO CURRENT_USER; DROP ROLE " + queueRole); err != nil {
			t.Error(err)
		}
	}()
	// No Worker has grants on this isolated database. The observer must still
	// report the API default without claiming Worker capability.
	exec(`REVOKE CREATE ON SCHEMA public FROM PUBLIC;
		CREATE SCHEMA fugue_backup_execution;
		REVOKE ALL ON SCHEMA fugue_backup_execution FROM PUBLIC;
		CREATE TABLE public.fugue_meta (key text PRIMARY KEY, value text, updated_at timestamptz);
		CREATE TABLE public.fugue_storage_maintenance_jobs
			(id text PRIMARY KEY, kind text, scope_id text, status text, updated_at timestamptz, body jsonb);
		CREATE TABLE public.fugue_backup_runs (id text, status text, trigger text, target_type text,
			target_json jsonb, lease_owner text, started_at timestamptz, finished_at timestamptz,
			artifact_count integer, bytes_written bigint);
		CREATE TABLE public.fugue_backup_artifacts (run_id text, kind text, status text,
			size_bytes bigint, object_key text, physical_deleted_at timestamptz);
		CREATE FUNCTION fugue_backup_execution.record_scan_v1(text)
			RETURNS timestamptz LANGUAGE sql AS 'SELECT statement_timestamp()';
		REVOKE ALL ON FUNCTION fugue_backup_execution.record_scan_v1(text) FROM PUBLIC;`)
	exec("ALTER TABLE public.fugue_storage_maintenance_jobs OWNER TO " + queueRole)
	checkUninstalled := func() {
		t.Helper()
		var unchanged bool
		err := db.QueryRowContext(ctx, `SELECT to_regclass('fugue_backup_execution.worker_observation_v1') IS NULL
			AND to_regclass('fugue_backup_execution.maintenance_observation_v1') IS NULL
			AND NOT has_schema_privilege($1,'fugue_backup_execution','USAGE')`, provider.Role).Scan(&unchanged)
		if err != nil || !unchanged {
			t.Fatalf("failed observation install left a view or grant: %t (%v)", unchanged, err)
		}
	}
	wrong := provider
	wrong.SystemID = "1"
	if err := InstallBackupQueueObservations(ctx, db, wrong); err == nil {
		t.Fatal("allowed installation on a different provider")
	}
	checkUninstalled()
	exec("GRANT SELECT (value) ON public.fugue_meta TO " + role)
	if err := InstallBackupQueueObservations(ctx, db, provider); err == nil {
		t.Fatal("allowed installation for a login that can read raw metadata")
	}
	checkUninstalled()
	exec("REVOKE SELECT (value) ON public.fugue_meta FROM " + role)
	applyStaging := func(system, database string) error {
		t.Helper()
		script, err := RenderBackupObservationStagingSQL(system, database)
		if err != nil {
			return err
		}
		// A failing psql -v ON_ERROR_STOP invocation closes its session. Clean
		// up the equivalent failed transaction before returning this connection.
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		if _, err := conn.ExecContext(ctx, script); err != nil {
			_, rollbackErr := conn.ExecContext(ctx, "ROLLBACK")
			if rollbackErr != nil {
				t.Fatal(rollbackErr)
			}
			return err
		}
		return nil
	}
	for _, identity := range [][2]string{{wrong.SystemID, provider.Database}, {provider.SystemID, "other_database"}} {
		if err := applyStaging(identity[0], identity[1]); err == nil {
			t.Fatal("staged on a different primary or database")
		}
		checkUninstalled()
	}
	if _, err := RenderBackupObservationStagingSQL(provider.SystemID, "fixture'; COMMIT;--"); err == nil {
		t.Fatal("render accepted a non-token database name")
	}
	exec("ALTER TABLE public.fugue_storage_maintenance_jobs ENABLE ROW LEVEL SECURITY")
	if err := applyStaging(provider.SystemID, provider.Database); err == nil {
		t.Fatal("staging unexpectedly bypassed a queue table protected by RLS")
	}
	checkUninstalled()
	exec("ALTER TABLE public.fugue_storage_maintenance_jobs DISABLE ROW LEVEL SECURITY")
	exec("ALTER DEFAULT PRIVILEGES IN SCHEMA fugue_backup_execution GRANT SELECT ON TABLES TO " + role)
	if err := applyStaging(provider.SystemID, provider.Database); err == nil {
		t.Fatal("staging exposed views through default privileges")
	}
	checkUninstalled()
	exec("ALTER DEFAULT PRIVILEGES IN SCHEMA fugue_backup_execution REVOKE SELECT ON TABLES FROM " + role)
	if err := applyStaging(provider.SystemID, provider.Database); err != nil {
		t.Fatal(err)
	}
	var private bool
	if err := db.QueryRowContext(ctx, `SELECT to_regclass('fugue_backup_execution.worker_observation_v1') IS NOT NULL
		AND to_regclass('fugue_backup_execution.maintenance_observation_v1') IS NOT NULL
		AND NOT has_table_privilege($1,'fugue_backup_execution.worker_observation_v1','SELECT')
		AND NOT has_table_privilege($1,'fugue_backup_execution.maintenance_observation_v1','SELECT')
		AND (SELECT relowner FROM pg_class WHERE oid='public.fugue_storage_maintenance_jobs'::regclass) = $2::regrole`,
		provider.Role, queueOwner).Scan(&private); err != nil || !private {
		t.Fatalf("staging did not install two private views: %t (%v)", private, err)
	}
	if err := applyStaging(provider.SystemID, provider.Database); err == nil {
		t.Fatal("private staging must not replace existing views")
	}
	t.Run("console-enrollment", func(t *testing.T) {
		testBackupObserverConsoleEnrollment(t, db, address, provider)
	})
	for range 2 {
		if err := InstallBackupQueueObservations(ctx, db, provider); err != nil {
			t.Fatal(err)
		}
	}
	u, err := url.Parse(address)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(provider.Role, "fixture-observer")
	reader, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	reject := func(p BackupExecutionObserver, db *sql.DB) {
		t.Helper()
		if report, err := p.Observe(ctx, db); err == nil {
			t.Fatalf("unexpected observation: %+v", report)
		}
	}
	reject(provider, db)
	reject(wrong, reader)
	if err := InstallBackupQueueObservations(ctx, reader, provider); err == nil {
		t.Fatal("observation login installed provider views")
	}
	maintenance, err := provider.ObserveMaintenance(ctx, reader)
	if err != nil || maintenance.Owner != "api" || maintenance.ExecutionOwner != "api" || maintenance.Queued != 0 {
		t.Fatalf("installed queue observation differs from API baseline: %+v (%v)", maintenance, err)
	}
	got, err := provider.Observe(ctx, reader)
	if err != nil || got.Owner != "api" || got.ScanAt != nil || got.OwnerAt != nil || got.WorkerScanCapable {
		t.Fatalf("initial observation: %+v (%v)", got, err)
	}
	exec(`INSERT INTO public.fugue_meta (key,value,updated_at) VALUES
		('backup-execution/owner/v1','worker',statement_timestamp()-interval '1 hour'),
		('backup-execution/scan/v1','` + backupObserverPod + `',statement_timestamp()-interval '1 second');`)
	got, err = provider.Observe(ctx, reader)
	if err != nil || got.Owner != "worker" || got.ScanPodUID == nil || *got.ScanPodUID != backupObserverPod || got.OwnerAt == nil {
		t.Fatalf("worker observation: %+v (%v)", got, err)
	}
	started := got.ObservedAt.Add(-time.Minute)
	if got.RequireWorkerProgress(backupObserverPod, started, time.Time{}) == nil {
		t.Fatal("accepted progress without the Worker login and scan grant")
	}
	exec("GRANT UPDATE (value) ON public.fugue_meta TO " + role)
	reject(provider, reader)
	exec("REVOKE UPDATE (value) ON public.fugue_meta FROM " + role)
	exec("GRANT SELECT (value) ON public.fugue_meta TO " + role)
	reject(provider, reader)
	exec("REVOKE SELECT (value) ON public.fugue_meta FROM " + role)
	exec("GRANT EXECUTE ON FUNCTION fugue_backup_execution.record_scan_v1(text) TO " + role)
	reject(provider, reader)
	exec("REVOKE EXECUTE ON FUNCTION fugue_backup_execution.record_scan_v1(text) FROM " + role)
	exec(`UPDATE public.fugue_meta SET value=NULL WHERE key='backup-execution/owner/v1'`)
	reject(provider, reader)
	exec(`UPDATE public.fugue_meta SET value='worker' WHERE key='backup-execution/owner/v1'`)
	exec(`UPDATE public.fugue_meta SET value='not-a-pod' WHERE key='backup-execution/scan/v1'`)
	reject(provider, reader)

	exec(`UPDATE public.fugue_meta SET value='` + backupObserverPod + `', updated_at=statement_timestamp()
		WHERE key='backup-execution/scan/v1'`)
	// Run this disposable fixture separately from the store's real Worker
	// fixture, which also creates this cluster-level login.
	exec(`CREATE ROLE fugue_backup_execution_worker LOGIN;
		GRANT USAGE ON SCHEMA fugue_backup_execution TO fugue_backup_execution_worker;
		GRANT EXECUTE ON FUNCTION fugue_backup_execution.record_scan_v1(text) TO fugue_backup_execution_worker`)
	defer func() {
		if _, err := db.Exec("DROP OWNED BY fugue_backup_execution_worker; DROP ROLE fugue_backup_execution_worker"); err != nil {
			t.Error(err)
		}
	}()
	const podName = "backup-execution-worker-abcd"
	queryArtifact := func(name, uid string, since time.Time) (BackupPostgresArtifactObservation, error) {
		return provider.ObservePostgresArtifact(ctx, reader, name, uid, since)
	}
	refuseArtifact := func(name, uid string, since time.Time, reason string) {
		t.Helper()
		report, err := queryArtifact(name, uid, since)
		if err == nil || !strings.Contains(err.Error(), reason) || report != (BackupPostgresArtifactObservation{}) {
			t.Fatalf("wanted rejection (%s), got %+v (%v)", reason, report, err)
		}
	}
	refuseArtifact(podName, backupObserverPod, started, "projection is unavailable")
	raw, err := os.ReadFile("../schemamigrate/backup_execution_artifact_observation.sql")
	if err != nil {
		t.Fatal(err)
	}
	exec(string(raw))
	exec(string(raw))
	refuseArtifact(podName, backupObserverPod, started, "projection is unavailable")
	const function = "fugue_backup_execution.worker_postgres_artifact_v1(text,text,timestamptz)"
	exec("GRANT EXECUTE ON FUNCTION " + function + " TO " + role)
	if got, err = provider.Observe(ctx, reader); err != nil || !got.WorkerScanCapable {
		t.Fatalf("scan-only observation with the exact optional grant = %+v (%v)", got, err)
	}
	refuseArtifact(podName, backupObserverPod, started, "no recent completed")
	exec(`INSERT INTO public.fugue_backup_runs
		VALUES ('private-run-id-a', 'succeeded', 'scheduled', 'app-database', '{}',
			'fugue-backup-execution-worker/` + podName + `_1780000031_b7b7b7b7b7b7',
			statement_timestamp()-interval '20 seconds', statement_timestamp()-interval '10 seconds', 1, 1024)`)
	refuseArtifact(podName, backupObserverPod, started, "no recent completed")
	exec(`INSERT INTO public.fugue_backup_artifacts VALUES
		('private-run-id-a','app-pg-dump','active',1024,'private-object-key-a',NULL)`)
	report, err := queryArtifact(podName, backupObserverPod, started)
	if err != nil || report.ArtifactCount != 1 || report.BytesWritten != 1024 || report.PodName != podName ||
		report.FinishedAt.IsZero() || report.OwnerAt == nil || !report.OwnerAt.Equal(*got.OwnerAt) {
		t.Fatalf("completion evidence = %+v (%v)", report, err)
	}
	if raw, err := json.Marshal(report); err != nil || strings.Contains(string(raw), "private-") ||
		strings.Contains(string(raw), "b7b7b7b7b7b7") {
		t.Fatalf("unexpected completion evidence output %s (%v)", raw, err)
	}

	refuseArtifact("backup-execution-worker-abc", backupObserverPod, started, "no recent completed")
	refuseArtifact(podName, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", started, "no fresh scan")
	refuseArtifact(podName, backupObserverPod, report.FinishedAt, "no recent completed")
	refuseArtifact("invalid/pod", backupObserverPod, started, "invalid")

	for _, tc := range []struct {
		reason string
		change string
		undo   string
	}{
		{"no recent completed", "UPDATE public.fugue_backup_runs SET status='running'", "UPDATE public.fugue_backup_runs SET status='succeeded'"},
		{"no recent completed", "UPDATE public.fugue_backup_runs SET trigger='manual'", "UPDATE public.fugue_backup_runs SET trigger='retry'"},
		{"no recent completed", `UPDATE public.fugue_backup_runs SET target_json='{"engine":"longhorn"}'`, `UPDATE public.fugue_backup_runs SET target_json='{"engine":"logical-pgdump"}'`},
		{"no recent completed", "UPDATE public.fugue_backup_artifacts SET physical_deleted_at=statement_timestamp()", "UPDATE public.fugue_backup_artifacts SET physical_deleted_at=NULL"},
		{"no recent completed", "UPDATE public.fugue_backup_artifacts SET status='expired'", "UPDATE public.fugue_backup_artifacts SET status='active'"},
		{"no recent completed", `UPDATE public.fugue_backup_runs SET started_at=statement_timestamp()-interval '8 hours',finished_at=statement_timestamp()-interval '7 hours';
			UPDATE public.fugue_meta SET updated_at=statement_timestamp()-interval '9 hours' WHERE key='backup-execution/owner/v1'`,
			`UPDATE public.fugue_backup_runs SET started_at=statement_timestamp()-interval '20 seconds',finished_at=statement_timestamp()-interval '10 seconds';
			UPDATE public.fugue_meta SET updated_at=statement_timestamp()-interval '1 hour' WHERE key='backup-execution/owner/v1'`},
		{"no recent completed", `UPDATE public.fugue_meta SET updated_at=statement_timestamp()-interval '1 second' WHERE key='backup-execution/owner/v1';
			UPDATE public.fugue_meta SET updated_at=statement_timestamp() WHERE key='backup-execution/scan/v1'`,
			"UPDATE public.fugue_meta SET updated_at=statement_timestamp()-interval '1 hour' WHERE key='backup-execution/owner/v1'"},
		{"no fresh scan", "UPDATE public.fugue_meta SET updated_at=statement_timestamp()-interval '3 minutes' WHERE key='backup-execution/scan/v1'",
			"UPDATE public.fugue_meta SET updated_at=statement_timestamp() WHERE key='backup-execution/scan/v1'"},
		{"identity, privileges", "GRANT SELECT (object_key) ON public.fugue_backup_artifacts TO " + role, "REVOKE SELECT (object_key) ON public.fugue_backup_artifacts FROM " + role},
		{"identity, privileges", "GRANT EXECUTE ON FUNCTION fugue_backup_execution.record_scan_v1(text) TO " + role, "REVOKE EXECUTE ON FUNCTION fugue_backup_execution.record_scan_v1(text) FROM " + role},
		{"identity, privileges", "ALTER FUNCTION " + function + " RESET search_path", "ALTER FUNCTION " + function + " SET search_path = pg_catalog, pg_temp"},
	} {
		exec(tc.change)
		refuseArtifact(podName, backupObserverPod, started.Add(-10*time.Hour), tc.reason)
		exec(tc.undo)
	}
	if _, err := queryArtifact(podName, backupObserverPod, started); err != nil {
		t.Fatalf("retry with all evidence restored: %v", err)
	}
}

func testBackupObserverConsoleEnrollment(t *testing.T, db *sql.DB, address string, provider BackupExecutionObserver) {
	t.Helper()
	provider.Role += "_console"
	role := pgx.Identifier{provider.Role}.Sanitize()
	ctx := t.Context()
	defer func() {
		if _, err := db.Exec("DROP OWNED BY " + role + "; DROP ROLE " + role); err != nil {
			t.Error(err)
		}
	}()
	// A fixed test secret and salt only; real enrollment takes an independently
	// generated SCRAM verifier, not a cleartext SQL argument.
	const secret = "fixture-console-observer"
	salt := []byte("0123456789abcdef")
	salted, err := pbkdf2.Key(sha256.New, secret, salt, 4096, 32)
	if err != nil {
		t.Fatal(err)
	}
	derive := func(label string) []byte {
		mac := hmac.New(sha256.New, salted)
		_, _ = mac.Write([]byte(label))
		return mac.Sum(nil)
	}
	stored := sha256.Sum256(derive("Client Key"))
	b64 := base64.StdEncoding.EncodeToString
	verifier := "SCRAM-SHA-256$4096:" + b64(salt) + "$" + b64(stored[:]) + ":" + b64(derive("Server Key"))
	enroll := func(p BackupExecutionObserver, credential string) error {
		t.Helper()
		script, err := RenderBackupObserverEnrollmentSQL(p)
		if err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, "psql", "-Xqw", "-v", "ON_ERROR_STOP=1", address)
		cmd.Stdin = strings.NewReader("\\set backup_observer_scram '" + credential + "'\n" + script)
		if output, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("console enrollment: %w: %s", err, output)
		}
		return nil
	}
	wrong := provider
	wrong.SystemID = "1"
	for _, c := range []struct {
		provider BackupExecutionObserver
		proof    string
	}{{wrong, verifier}, {provider, "not-a-verifier"}} {
		if err := enroll(c.provider, c.proof); err == nil {
			t.Fatal("console enrollment accepted a false primary or invalid credential")
		}
		var exists bool
		if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pg_roles WHERE rolname=$1)`, provider.Role).Scan(&exists); err != nil || exists {
			t.Fatalf("failed console enrollment left a login: %t (%v)", exists, err)
		}
	}
	if err := enroll(provider, verifier); err != nil {
		t.Fatal(err)
	}
	if err := enroll(provider, verifier); err == nil {
		t.Fatal("console enrollment changed an existing login")
	}
	u, err := url.Parse(address)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(provider.Role, secret)
	reader, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := provider.ObserveMaintenance(ctx, reader); err != nil {
		t.Fatal(err)
	}
	var defaultReadOnly bool
	if err := reader.QueryRowContext(ctx, `SELECT current_setting('default_transaction_read_only')='on'`).Scan(&defaultReadOnly); err != nil || !defaultReadOnly {
		t.Fatalf("observer session is not read-only by default: %t (%v)", defaultReadOnly, err)
	}
	if _, err := reader.ExecContext(ctx, `SELECT value FROM public.fugue_meta LIMIT 0`); err == nil {
		t.Fatal("observer can read raw metadata")
	}
}
