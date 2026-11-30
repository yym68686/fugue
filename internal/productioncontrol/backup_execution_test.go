package productioncontrol

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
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
	exec("CREATE ROLE " + role + " LOGIN PASSWORD 'fixture-observer'")
	defer func() {
		if _, err := db.Exec("DROP OWNED BY " + role + "; DROP ROLE " + role); err != nil {
			t.Error(err)
		}
	}()
	// No Worker has grants on this isolated database. The observer must still
	// report the API default without claiming Worker capability.
	exec(`REVOKE CREATE ON SCHEMA public FROM PUBLIC;
		CREATE SCHEMA fugue_backup_execution;
		REVOKE ALL ON SCHEMA fugue_backup_execution FROM PUBLIC;
		CREATE TABLE public.fugue_meta (key text PRIMARY KEY, value text, updated_at timestamptz);
		CREATE FUNCTION fugue_backup_execution.record_scan_v1(text)
			RETURNS timestamptz LANGUAGE sql AS 'SELECT statement_timestamp()';
		REVOKE ALL ON FUNCTION fugue_backup_execution.record_scan_v1(text) FROM PUBLIC;`)
	raw, err := os.ReadFile("../schemamigrate/backup_execution_observation.sql")
	if err != nil {
		t.Fatal(err)
	}
	exec(string(raw))
	exec(string(raw))
	exec("GRANT USAGE ON SCHEMA fugue_backup_execution TO " + role +
		"; GRANT SELECT ON fugue_backup_execution.worker_observation_v1 TO " + role +
		"; GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO " + role)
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
	wrong := provider
	wrong.SystemID = "1"
	reject(wrong, reader)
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
}
