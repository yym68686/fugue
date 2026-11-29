package store

import (
	"bytes"
	"encoding/base64"
	"testing"

	"fugue/internal/backupcredential"
	"fugue/internal/model"
)

func TestPostgresBackupWorkerCredentialBackfillAndRotation(t *testing.T) {
	clearDefaultDataBackendEnv(t)
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "test-legacy-backup-key")
	db := newStoreTestDatabase(t, "")
	if err := db.Init(); err != nil {
		t.Fatal(err)
	}
	create := func(name string, credentials model.DataBackendCredentials) model.BackupBackend {
		t.Helper()
		backend, err := db.CreateBackupBackend(model.BackupBackend{
			Name: name, Provider: model.DataBackendProviderCloudflareR2, Bucket: name,
			Endpoint: "https://storage.example.test", Credentials: credentials,
		})
		if err != nil {
			t.Fatal(err)
		}
		return backend
	}
	first := model.DataBackendCredentials{AccessKeyID: "first-access", SecretAccessKey: "first-secret", Token: "first-token"}
	second := model.DataBackendCredentials{AccessKeyID: "second-access", SecretAccessKey: "second-secret"}
	legacy := create("legacy", first)
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	if err := db.ConfigureBackupCredentials(key); err != nil {
		t.Fatal(err)
	}
	envelope, err := backupcredential.New(key)
	if err != nil {
		t.Fatal(err)
	}
	check := func(backend model.BackupBackend, want model.DataBackendCredentials) {
		t.Helper()
		binding := backupcredential.Binding{BackendID: backend.ID}
		var sealed, sourceHash string
		if err := db.db.QueryRow(`SELECT id, COALESCE(tenant_id,''), worker_ciphertext, worker_source_sha256,
encode(sha256(convert_to(ciphertext,'UTF8')),'hex') FROM fugue_backup_backend_secrets WHERE backend_id=$1`,
			backend.ID).Scan(&binding.SecretID, &binding.TenantID, &sealed, &binding.Revision, &sourceHash); err != nil {
			t.Fatal(err)
		}
		got, err := envelope.Open(binding, sealed)
		if sourceHash != binding.Revision || got != want || err != nil {
			t.Fatalf("backup worker credential did not match its legacy source: %v", err)
		}
		forUse, err := db.GetBackupBackendForUse(backend.ID, "", true)
		if err != nil || forUse.Credentials != want {
			t.Fatalf("legacy API credential did not match: %v", err)
		}
	}
	if n, err := db.BackfillBackupWorkerCredentials(t.Context(), 1); n != 1 || err != nil {
		t.Fatalf("backfill converted %d rows: %v", n, err)
	}
	check(legacy, first)
	check(create("dual-write", second), second)
	if _, err := db.RotateBackupBackendCredentials(legacy.ID, "", true, second); err != nil {
		t.Fatal(err)
	}
	check(legacy, second)
	if n, err := db.BackfillBackupWorkerCredentials(t.Context(), 1); n != 0 || err != nil {
		t.Fatalf("backfill repeated an existing write: n=%d, err=%v", n, err)
	}
}
