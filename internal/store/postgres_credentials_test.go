package store

import (
	"context"
	"errors"
	"net/url"
	"os"
	"testing"

	"fugue/internal/model"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
)

func TestPostgresCredentialAssignmentPersistsAndRejectsStaleIntent(t *testing.T) {
	f := newManagedPostgresPlacementFixture(t, false)
	original := f.service
	next, err := f.store.AssignManagedPostgresCredentialSecret(original, "stable-credential")
	mustNoErr(t, err)
	testkit.Require(t, !(next.Spec.Postgres.Password != original.Spec.Postgres.Password || next.Spec.Postgres.ServiceName != original.Spec.Postgres.ServiceName), "assignment changed database configuration")
	if _, err = f.store.AssignManagedPostgresCredentialSecret(original, "stable-credential"); err != nil {
		t.Fatal("idempotent assignment", err)
	}
	if _, err = f.store.AssignManagedPostgresCredentialSecret(original, "another-credential"); !errors.Is(err, ErrConflict) {
		t.Fatal("changed identity was accepted", err)
	}
	omitted := *model.CloneAppPostgresSpec(next.Spec.Postgres)
	omitted.CredentialSecretName = ""
	updated, err := f.store.UpdateBackingServiceSpec(next.ID, model.BackingServiceSpec{Postgres: &omitted})
	testkit.Require(t, !(err != nil || updated.Spec.Postgres.CredentialSecretName != "stable-credential"), "ordinary update erased persisted identity", err)
	stale := cloneBackingService(original)
	stale.Spec.Postgres.Password = "different"
	if _, err = f.store.AssignManagedPostgresCredentialSecret(stale, "stable-credential"); !errors.Is(err, ErrConflict) {
		t.Fatal("stale password intent accepted", err)
	}
	changed := *model.CloneAppPostgresSpec(next.Spec.Postgres)
	changed.CredentialSecretName = "foreign-credential"
	if _, err = f.store.UpdateBackingServiceSpec(next.ID, model.BackingServiceSpec{Postgres: &changed}); !errors.Is(err, ErrInvalidInput) {
		t.Fatal("caller changed server-owned identity", err)
	}
	if err := reconcileManagedPostgresRuntimeResources(&changed, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatal("caller supplied new identity", err)
	}
}

func TestPostgresCredentialAssignmentLiveStore(t *testing.T) {
	address := os.Getenv("FUGUE_CREDENTIAL_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("requires disposable local credential-test database")
	}
	parsed, err := url.Parse(address)
	testkit.Require(t, !(err != nil || (parsed.Hostname() != "127.0.0.1" && parsed.Hostname() != "localhost") || parsed.Path != "/fugue_credential_test"), "requires exact local test database")
	s := New(address)
	mustNoErr(t, s.ensureDatabaseReady())
	mustNoErr(t, schemamigrate.MigrateEdgeInstanceFencing(context.Background(), address))
	mustNoErr(t, s.Init())
	tenant := mustCreateTenant(t, s, "credential transaction")
	project := mustCreateProject(t, s, tenant.ID, "credential-test", "")
	service, err := s.CreateBackingService(tenant.ID, project.ID, "database", "", model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Password: "unchanged-test-password", StorageSize: "1Gi"}})
	mustNoErr(t, err)
	next, err := s.AssignManagedPostgresCredentialSecret(service, "persisted-credential")
	mustNoErr(t, err)
	stored, err := s.GetBackingService(service.ID)
	mustNoErr(t, err)
	testkit.Require(t, !(stored.Spec.Postgres.CredentialSecretName != next.Spec.Postgres.CredentialSecretName || stored.Spec.Postgres.Password != service.Spec.Postgres.Password), "database intent was not preserved")
	stale := cloneBackingService(service)
	stale.Spec.Postgres.Password = "stale-password"
	if _, err = s.AssignManagedPostgresCredentialSecret(stale, "persisted-credential"); !errors.Is(err, ErrConflict) {
		t.Fatal("stale SQL transaction accepted", err)
	}
	if _, err = s.AssignManagedPostgresCredentialSecret(service, "persisted-credential"); err != nil {
		t.Fatal("idempotent SQL retry failed", err)
	}
}
