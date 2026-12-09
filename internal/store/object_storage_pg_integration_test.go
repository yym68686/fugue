package store

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

func TestObjectStoragePostgresIntegration(t *testing.T) {
	address := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("set disposable loopback FUGUE_TEST_DATABASE_URL")
	}
	u, err := url.Parse(address)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.Contains(u.Path, "fugue_test")), "requires disposable loopback database")
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "synthetic-object-storage-pg-key")
	s := New(address)
	testkit.NoErr(t, s.ensureDatabaseReady())
	defer s.db.Close()
	// Exercise the independent migration twice over the baseline schema.
	for i := 0; i < 2; i++ {
		testkit.NoErr(t, schemamigrate.MigrateObjectStorage(context.Background(), address))
	}
	tenant := mustCreateTenant(t, s, model.NewID("s3test"))
	defer s.db.Exec("DELETE FROM fugue_tenants WHERE id=$1", tenant.ID)
	project := mustCreateProject(t, s, tenant.ID, "analytics", "")
	v := model.ObjectStore{ID: model.NewID("objects"), TenantID: tenant.ID, ProjectID: project.ID, Name: "events", Status: "active", CreatedAt: time.Now().UTC()}
	testkit.NoErr(t, s.SaveObjectStore(v))
	defer s.db.Exec("DELETE FROM fugue_object_stores WHERE id=$1", v.ID)
	secret, err := s.SealObjectStorageSecret(model.DataBackendCredentials{SecretAccessKey: "synthetic-secret"})
	mustNoErr(t, err)
	r2, r2Err := s.GetObjectStorageConfig()
	testkit.Require(t, !(r2Err != nil && !errors.Is(r2Err, ErrNotFound)), r2Err)
	t.Cleanup(func() {
		testDB := New(address)
		if err := testDB.ensureDatabaseReady(); err != nil {
			t.Error(err)
			return
		}
		defer testDB.db.Close()
		if r2Err == nil {
			if err := testDB.SaveObjectStorageConfig(r2); err != nil {
				t.Error(err)
			}
		} else if _, err := testDB.db.Exec("DELETE FROM fugue_object_storage_config WHERE id='platform'"); err != nil {
			t.Error(err)
		}
		if _, err := testDB.db.Exec("DELETE FROM fugue_object_storage_providers WHERE provider=$1", model.DataBackendProviderBackblazeB2); err != nil {
			t.Error(err)
		}
	})
	mustNoErr(t, s.SaveBackblazeB2Config(model.ObjectStorageProviderConfig{AccountID: "test-b2", Secret: secret}))
	mustNoErr(t, s.SaveObjectStorageConfig(model.ObjectStorageConfig{AccountID: "test-r2"}))
	b2, err := s.GetBackblazeB2Config()
	testkit.Require(t, !(err != nil || b2.AccountID != "test-b2" || b2.Secret.Ciphertext != secret.Ciphertext), "R2 config write changed B2 provider configuration", err)
	rec := model.ObjectStorageCredentialRecord{Credential: model.ObjectStorageCredential{ID: model.NewID("grant"), StoreID: v.ID, Name: "reader", Status: "active"}, Secret: secret}
	testkit.NoErr(t, s.SaveObjectStorageCredential(rec))
	defer s.db.Exec("DELETE FROM fugue_object_storage_credentials WHERE id=$1", rec.Credential.ID)
	rows, err := s.ListObjectStores(tenant.ID, project.ID)
	testkit.Require(t, !(err != nil || len(rows) != 1), "missing own store", err)
	rows, err = s.ListObjectStores("another-tenant", project.ID)
	testkit.Require(t, !(err != nil || len(rows) != 0), "tenant filter leaked store", err)
	grants, err := s.ListObjectStorageCredentials(v.ID)
	testkit.Require(t, !(err != nil || len(grants) != 1), "missing grant", err)
	decoded, err := s.OpenObjectStorageSecret(grants[0].Secret)
	testkit.Require(t, !(err != nil || decoded.SecretAccessKey != "synthetic-secret"), "encrypted roundtrip failed", err)
	duplicate := v
	duplicate.ID = model.NewID("duplicate")
	if err = s.SaveObjectStore(duplicate); !errors.Is(err, ErrConflict) {
		t.Fatal("duplicate name not rejected", err)
	}
	if _, err = s.DeleteTenant(tenant.ID); err == nil {
		t.Fatal("deleted owner while object store exists")
	}
	if err = s.DeleteObjectStore(v.ID); !errors.Is(err, ErrConflict) {
		t.Fatal("deleted active metadata", err)
	}
	v.Status = "deleting"
	testkit.NoErr(t, s.SaveObjectStore(v))
	if err = s.DeleteObjectStore(v.ID); !errors.Is(err, ErrConflict) {
		t.Fatal("deleted metadata with active grant", err)
	}
	rec.Credential.Status = "revoked"
	rec.Secret = model.DataBackendSecret{}
	testkit.NoErr(t, s.SaveObjectStorageCredential(rec))
	testkit.NoErr(t, s.DeleteObjectStore(v.ID))
	if _, err = s.GetObjectStore(v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("store metadata retained", err)
	}
	if grants, err = s.ListObjectStorageCredentials(v.ID); err != nil || len(grants) != 0 {
		t.Fatal("grants retained", err)
	}
}
