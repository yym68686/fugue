package integration_test

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"fugue/internal/backupinventory"
	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
	"fugue/internal/schemamigrate"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestPostgresInventoryWorkerPreservesCheckpointAndCredentialBinding(t *testing.T) {
	ctx := t.Context()
	dsn := testpostgres.Database(t, "")
	api := store.New(dsn)
	t.Cleanup(func() { _ = api.Close() })
	testkit.NoErr(t, api.BootstrapSchema())
	testkit.NoErr(t, schemamigrate.MigrateBoundedContent(ctx, dsn))
	admin, err := sql.Open("pgx", dsn)
	testkit.NoErr(t, err)
	defer admin.Close()
	execSQL := func(query string) {
		t.Helper()
		testkit.NoErr(t, testkit.Err(admin.ExecContext(ctx, query)))
	}
	execSQL(`REVOKE CREATE ON SCHEMA public FROM PUBLIC`)
	var systemID, database string
	testkit.NoErr(t, admin.QueryRowContext(ctx, `SELECT system_identifier::text, current_database() FROM pg_control_system()`).Scan(&systemID, &database))
	const password = "inventory-fixture"
	const fixtureUID = "a1000000-0000-0000-0000-000000000001"
	builder := exec.CommandContext(ctx, "python3", "-B", "-c", `
import sys
from scripts.apply_backup_inventory_handoff import activation_sql
from scripts.provision_backup_inventory import InventoryProvision, ROLE, SCHEMA, SECRET
from scripts.provision_observation_worker_database import scram_verifier
uid = sys.argv[4]
provision = InventoryProvision({"schema": SCHEMA, "namespace": "inventory-fixture", "cluster": "inventory-fixture",
    "clusterUID": uid, "systemID": sys.argv[1], "database": sys.argv[2], "role": ROLE, "secret": SECRET})
print(provision.role_sql(uid, scram_verifier(sys.argv[3])))
print("-- fixture separates installation and activation --")
print(activation_sql(provision, uid))
`, systemID, database, password, fixtureUID)
	builder.Dir = "../../.."
	installer, err := builder.CombinedOutput()
	testkit.NoErrf(t, err, "render inventory capability: %v\n%s", err, installer)
	installationSQL, activationSQL, ok := strings.Cut(string(installer), "-- fixture separates installation and activation --\n")
	testkit.Require(t, ok, "worker fixture did not produce installation and activation statements")
	apply := func(script string) error {
		t.Helper()
		psql := exec.CommandContext(ctx, "psql", dsn, "-Xq", "-v", "ON_ERROR_STOP=1")
		psql.Stdin = strings.NewReader(script)
		if output, err := psql.CombinedOutput(); err != nil {
			return fmt.Errorf("execute inventory fixture SQL: %w\n%s", err, output)
		}
		return nil
	}
	testkit.NoErr(t, apply(installationSQL))
	defer func() {
		testkit.CheckNoErr(t, testkit.Err(admin.Exec(`DROP OWNED BY fugue_backup_inventory_worker; DROP ROLE fugue_backup_inventory_worker;`)))
	}()
	testkit.NoErr(t, apply(installationSQL))
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32))
	testkit.NoErr(t, api.ConfigureBackupCredentials(key))
	backend, err := api.CreateBackupBackend(model.BackupBackend{Name: "archive", Provider: model.DataBackendProviderCloudflareR2, Bucket: "archive", Endpoint: "https://archive.example.test", Credentials: model.DataBackendCredentials{AccessKeyID: "archive-user", SecretAccessKey: "archive-secret"}})
	testkit.NoErr(t, err)
	workerURL, err := url.Parse(dsn)
	testkit.NoErr(t, err)
	workerURL.User = url.UserPassword("fugue_backup_inventory_worker", password)
	open := func() *backupinventory.WorkerStore {
		t.Helper()
		worker := testkit.Must(backupinventory.OpenWorkerStore(ctx, workerURL.String(), key))(t)
		return worker
	}
	worker := open()
	defer worker.Close()
	workerDB, err := sql.Open("pgx", workerURL.String())
	testkit.NoErr(t, err)
	defer workerDB.Close()
	testkit.NoErr(t, workerDB.PingContext(ctx), "open dedicated worker login")
	testkit.WantErr(t, testkit.Err(workerDB.ExecContext(ctx, `SELECT ciphertext FROM public.fugue_backup_backend_secrets`)), "worker can read shared credential storage")
	testkit.WantErr(t, testkit.Err(workerDB.ExecContext(ctx, `SELECT * FROM fugue_backup_inventory.progress`)), "worker can access the durable progress ledger directly")
	checkBackend := func(reader *backupinventory.WorkerStore) {
		t.Helper()
		prior := testkit.Must(api.GetBackupBackendForUse(backend.ID, "", true))(t)
		got := testkit.Must(reader.BackendForInventory(backend.ID))(t)
		// pgx returns local time while to_jsonb uses the database time zone.
		// Inventory keys exclude these two timestamps. Still verify their
		// instants, and compare every checkpoint input without alteration.
		prior.CreatedAt, got.CreatedAt = prior.CreatedAt.UTC(), got.CreatedAt.UTC()
		prior.UpdatedAt, got.UpdatedAt = prior.UpdatedAt.UTC(), got.UpdatedAt.UTC()
		oldJSON := testkit.Must(json.Marshal(prior))(t)
		newJSON := testkit.Must(json.Marshal(got))(t)
		testkit.Require(t, bytes.Equal(oldJSON, newJSON), "worker backend differs from the API projection")
	}
	checkBackend(worker)
	testkit.NoErr(t, testkit.Err(admin.Exec(`UPDATE fugue_backup_backends SET credential_secret_id='' WHERE id=$1`, backend.ID)))
	checkBackend(worker)
	testkit.NoErr(t, testkit.Err(admin.Exec(`UPDATE fugue_backup_backends SET credential_secret_id='mismatched' WHERE id=$1`, backend.ID)))
	testkit.WantErr(t, testkit.Err(worker.BackendForInventory(backend.ID)), "worker accepted a mismatched credential reference")
	testkit.NoErr(t, testkit.Err(admin.Exec(`UPDATE fugue_backup_backends SET credential_secret_id='' WHERE id=$1`, backend.ID)))
	namespace := sha256.Sum256([]byte("archive"))
	replace := func(inventoryscan.Pages, []byte) (inventoryscan.Pages, error) {
		return inventoryscan.Pages{Metadata: []byte(`{"cursor":"second"}`)}, nil
	}
	if held, err := worker.UpdatePages(ctx, namespace, replace, nil); held || err != nil {
		t.Fatalf("standby obtained the checkpoint writer: %v", err)
	}
	legacy := api.BackupInventoryCheckpointWriter()
	if held, err := legacy.Update(ctx, namespace, nil, func([]byte) ([]byte, error) { return []byte(`{"cursor":"first"}`), nil }); !held || err != nil {
		t.Fatalf("old API could not write the initial cursor: %v", err)
	}
	inFlight, err := admin.BeginTx(ctx, nil)
	testkit.NoErr(t, err)
	defer inFlight.Rollback()
	testkit.NoErr(t, testkit.Err(inFlight.ExecContext(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended('backup-inventory-writer/v1',0))`)))
	activation := make(chan error, 1)
	go func() { activation <- apply(activationSQL) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiting bool
		testkit.NoErr(t, admin.QueryRowContext(ctx, `WITH k AS (SELECT hashtextextended('backup-inventory-writer/v1',0) id)
SELECT EXISTS (SELECT FROM pg_locks l CROSS JOIN k WHERE l.locktype='advisory' AND l.objsubid=1
    AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND NOT l.granted
    AND l.mode='ExclusiveLock' AND l.classid=((k.id >> 32) & 4294967295)::oid AND l.objid=(k.id & 4294967295)::oid)`).Scan(&waiting))
		if waiting {
			break
		}
		select {
		case err := <-activation:
			t.Fatalf("transfer completed before the in-flight page released its lock: %v", err)
		default:
		}
		testkit.Require(t, !time.Now().After(deadline), "handoff did not queue behind the current page")
		time.Sleep(10 * time.Millisecond)
	}
	if held, err := legacy.Update(ctx, namespace, nil, func([]byte) ([]byte, error) {
		t.Fatal("a new API page overtook the pending handoff")
		return nil, nil
	}); held || err != nil {
		t.Fatalf("new API page could not be fenced while handoff was queued: %v", err)
	}
	testkit.NoErr(t, inFlight.Rollback())
	testkit.NoErr(t, <-activation)
	if held, err := legacy.Update(ctx, namespace, nil, func([]byte) ([]byte, error) {
		t.Fatal("old API reentered the page after transfer")
		return nil, nil
	}); held || err != nil {
		t.Fatalf("API retained the write fence: %v", err)
	}
	if held, err := worker.UpdatePages(ctx, namespace, func(_ inventoryscan.Pages, raw []byte) (inventoryscan.Pages, error) {
		testkit.Require(t, string(raw) == `{"cursor":"first"}`, "worker did not recover the API cursor")
		return inventoryscan.Pages{Metadata: []byte(`{"cursor":"second","Checkpoint":{"Error":"list_failed","Current":{"Pages":1}}}`), Pages: map[string][]byte{"leaf": []byte("object")}}, nil
	}, nil); !held || err != nil {
		t.Fatalf("worker did not preserve the first page: %v", err)
	}
	testkit.Require(t, worker.LastCommit() == 0, "a retry checkpoint appeared as a successful listing in worker metrics")
	testkit.NoErr(t, worker.Close())
	var progress int64
	if err := admin.QueryRow(`SELECT COALESCE((SELECT committed_pages FROM fugue_backup_inventory.progress),0)`).Scan(&progress); err != nil || progress != 0 {
		t.Fatalf("a retry checkpoint counted as a successful object listing: count=%d, err=%v", progress, err)
	}
	replacement := open()
	defer replacement.Close()
	if held, err := replacement.UpdatePages(ctx, namespace, func(p inventoryscan.Pages, raw []byte) (inventoryscan.Pages, error) {
		testkit.Require(t, !(len(raw) != 0 || string(p.Metadata) != `{"cursor":"second","Checkpoint":{"Error":"list_failed","Current":{"Pages":1}}}` || string(p.Pages["leaf"]) != "object"), "replacement did not resume the persisted worker cursor")
		return inventoryscan.Pages{Metadata: []byte(`{"cursor":"done","Checkpoint":{"Error":"","Complete":{"Pages":2}}}`), Listed: true}, nil
	}, nil); !held || err != nil {
		t.Fatalf("replacement could not write the next page: %v", err)
	}
	testkit.Require(t, replacement.LastCommit() != 0, "the resumed listing did not update worker metrics")
	pages, raw, err := legacy.Read(ctx, namespace)
	testkit.Requiref(t, !(err != nil || len(raw) != 0 || len(pages.Pages) != 0 || string(pages.Metadata) != `{"cursor":"done","Checkpoint":{"Error":"","Complete":{"Pages":2}}}`), "existing API read did not see the migrated cursor: %v", err)
	if err := admin.QueryRow(`SELECT committed_pages FROM fugue_backup_inventory.progress WHERE id`).Scan(&progress); err != nil || progress != 1 {
		t.Fatalf("the resumed listing did not commit progress together with its cursor: count=%d, err=%v", progress, err)
	}
	oldAPI := store.New(dsn)
	defer oldAPI.Close()
	testkit.NoErr(t, oldAPI.BootstrapSchema())
	testkit.NoErr(t, testkit.Err(oldAPI.RotateBackupBackendCredentials(backend.ID, "", true, model.DataBackendCredentials{AccessKeyID: "rotated-user", SecretAccessKey: "rotated-secret"})))
	testkit.WantErr(t, testkit.Err(replacement.BackendForInventory(backend.ID)), "worker accepted stale credentials following a legacy rotation")
	if count, err := api.BackfillBackupWorkerCredentials(ctx, 10); count != 1 || err != nil {
		t.Fatalf("could not recover the rotation: count=%d, err=%v", count, err)
	}
	checkBackend(replacement)
}
