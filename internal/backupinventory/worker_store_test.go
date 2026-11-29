package backupinventory

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"os/exec"
	"strings"
	"testing"

	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
	"fugue/internal/schemamigrate"
	"fugue/internal/store"
	"fugue/internal/testpostgres"
)

func TestPostgresInventoryWorkerPreservesCheckpointAndCredentialBinding(t *testing.T) {
	ctx := t.Context()
	dsn := testpostgres.Database(t, "")
	api := store.New(dsn)
	t.Cleanup(func() { _ = api.Close() })
	if err := api.BootstrapSchema(); err != nil {
		t.Fatal(err)
	}
	if err := schemamigrate.MigrateBoundedContent(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	execSQL := func(query string) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	execSQL(`REVOKE CREATE ON SCHEMA public FROM PUBLIC`)
	var systemID, database string
	if err := admin.QueryRowContext(ctx, `SELECT system_identifier::text, current_database() FROM pg_control_system()`).Scan(&systemID, &database); err != nil {
		t.Fatal(err)
	}
	const password = "inventory-fixture"
	builder := exec.CommandContext(ctx, "python3", "-B", "-c", `
import sys
from scripts.provision_backup_inventory import InventoryProvision, ROLE, SCHEMA, SECRET
from scripts.provision_observation_worker_database import scram_verifier
uid = "a1000000-0000-0000-0000-000000000001"
provision = InventoryProvision({"schema": SCHEMA, "namespace": "inventory-fixture", "cluster": "inventory-fixture",
    "clusterUID": uid, "systemID": sys.argv[1], "database": sys.argv[2], "role": ROLE, "secret": SECRET})
print(provision.role_sql(uid, scram_verifier(sys.argv[3])))
`, systemID, database, password)
	builder.Dir = "../.."
	installer, err := builder.CombinedOutput()
	if err != nil {
		t.Fatalf("render inventory capability: %v\n%s", err, installer)
	}
	install := func() {
		t.Helper()
		psql := exec.CommandContext(ctx, "psql", dsn, "-Xq", "-v", "ON_ERROR_STOP=1")
		psql.Stdin = strings.NewReader(string(installer))
		if output, err := psql.CombinedOutput(); err != nil {
			t.Fatalf("install inventory capability: %v\n%s", err, output)
		}
	}
	install()
	defer func() {
		if _, err := admin.Exec(`DROP OWNED BY fugue_backup_inventory_worker; DROP ROLE fugue_backup_inventory_worker;`); err != nil {
			t.Error(err)
		}
	}()
	install()
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32))
	if err := api.ConfigureBackupCredentials(key); err != nil {
		t.Fatal(err)
	}
	backend, err := api.CreateBackupBackend(model.BackupBackend{Name: "archive", Provider: model.DataBackendProviderCloudflareR2,
		Bucket: "archive", Endpoint: "https://archive.example.test", Credentials: model.DataBackendCredentials{
			AccessKeyID: "archive-user", SecretAccessKey: "archive-secret"}})
	if err != nil {
		t.Fatal(err)
	}
	workerURL, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	workerURL.User = url.UserPassword(inventoryRole, password)
	open := func() *WorkerStore {
		t.Helper()
		worker, err := OpenWorkerStore(ctx, workerURL.String(), key)
		if err != nil {
			t.Fatal(err)
		}
		return worker
	}
	worker := open()
	defer worker.Close()
	if _, err := worker.db.Exec(`SELECT ciphertext FROM public.fugue_backup_backend_secrets`); err == nil {
		t.Fatal("worker can read shared credential storage")
	}
	checkBackend := func(reader *WorkerStore) {
		t.Helper()
		prior, err := api.GetBackupBackendForUse(backend.ID, "", true)
		if err != nil {
			t.Fatal(err)
		}
		got, err := reader.BackendForInventory(backend.ID)
		if err != nil {
			t.Fatal(err)
		}
		oldJSON, _ := json.Marshal(prior)
		newJSON, _ := json.Marshal(got)
		if !bytes.Equal(oldJSON, newJSON) {
			t.Fatal("backend projection changed the existing checkpoint identity")
		}
	}
	checkBackend(worker)
	if _, err := admin.Exec(`UPDATE fugue_backup_backends SET credential_secret_id='' WHERE id=$1`, backend.ID); err != nil {
		t.Fatal(err)
	}
	checkBackend(worker)
	if _, err := admin.Exec(`UPDATE fugue_backup_backends SET credential_secret_id='mismatched' WHERE id=$1`, backend.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := worker.BackendForInventory(backend.ID); err == nil {
		t.Fatal("worker accepted a mismatched credential reference")
	}
	if _, err := admin.Exec(`UPDATE fugue_backup_backends SET credential_secret_id='' WHERE id=$1`, backend.ID); err != nil {
		t.Fatal(err)
	}

	namespace := sha256.Sum256([]byte("archive"))
	replace := func(inventoryscan.Pages, []byte) (inventoryscan.Pages, error) {
		return inventoryscan.Pages{Metadata: []byte(`{"cursor":"second"}`)}, nil
	}
	if held, err := worker.UpdatePages(ctx, namespace, replace, nil); held || err != nil {
		t.Fatalf("standby obtained the checkpoint writer: %v", err)
	}
	legacy := api.BackupInventoryCheckpointWriter()
	if held, err := legacy.Update(ctx, namespace, nil, func([]byte) ([]byte, error) {
		return []byte(`{"cursor":"first"}`), nil
	}); !held || err != nil {
		t.Fatalf("old API could not write the initial cursor: %v", err)
	}
	if held, err := api.TransferBackupInventoryToWorker(ctx); !held || err != nil {
		t.Fatalf("test ownership transfer failed: %v", err)
	}
	if held, err := legacy.Update(ctx, namespace, nil, func([]byte) ([]byte, error) {
		t.Fatal("old API reentered the page after transfer")
		return nil, nil
	}); held || err != nil {
		t.Fatalf("API retained the write fence: %v", err)
	}
	if held, err := worker.UpdatePages(ctx, namespace, func(_ inventoryscan.Pages, raw []byte) (inventoryscan.Pages, error) {
		if string(raw) != `{"cursor":"first"}` {
			t.Fatal("worker did not recover the API cursor")
		}
		return inventoryscan.Pages{Metadata: []byte(`{"cursor":"second"}`), Pages: map[string][]byte{"leaf": []byte("object")}}, nil
	}, nil); !held || err != nil {
		t.Fatalf("worker did not preserve the first page: %v", err)
	}
	if err := worker.Close(); err != nil {
		t.Fatal(err)
	}
	replacement := open()
	defer replacement.Close()
	if held, err := replacement.UpdatePages(ctx, namespace, func(p inventoryscan.Pages, raw []byte) (inventoryscan.Pages, error) {
		if len(raw) != 0 || string(p.Metadata) != `{"cursor":"second"}` || string(p.Pages["leaf"]) != "object" {
			t.Fatal("replacement did not resume the persisted worker cursor")
		}
		return inventoryscan.Pages{Metadata: []byte(`{"cursor":"done"}`)}, nil
	}, nil); !held || err != nil {
		t.Fatalf("replacement could not write the next page: %v", err)
	}
	pages, raw, err := legacy.Read(ctx, namespace)
	if err != nil || len(raw) != 0 || len(pages.Pages) != 0 || string(pages.Metadata) != `{"cursor":"done"}` {
		t.Fatalf("existing API read did not see the migrated cursor: %v", err)
	}
	oldAPI := store.New(dsn)
	defer oldAPI.Close()
	if err := oldAPI.BootstrapSchema(); err != nil {
		t.Fatal(err)
	}
	if _, err := oldAPI.RotateBackupBackendCredentials(backend.ID, "", true,
		model.DataBackendCredentials{AccessKeyID: "rotated-user", SecretAccessKey: "rotated-secret"}); err != nil {
		t.Fatal(err)
	}
	if _, err := replacement.BackendForInventory(backend.ID); err == nil {
		t.Fatal("worker accepted stale credentials following a legacy rotation")
	}
	if count, err := api.BackfillBackupWorkerCredentials(ctx, 10); count != 1 || err != nil {
		t.Fatalf("could not recover the rotation: count=%d, err=%v", count, err)
	}
	checkBackend(replacement)
}
