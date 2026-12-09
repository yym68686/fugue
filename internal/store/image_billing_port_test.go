package store

import (
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestImageStorageBillingCommitIsTenantBound(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	owner := mustCreateTenant(t, s, "image storage owner")
	other := mustCreateTenant(t, s, "other image storage tenant")
	var ownerAppID string
	for _, tenant := range []model.Tenant{owner, other} {
		project := mustCreateProject(t, s, tenant.ID, "storage measurement", "")
		app, err := s.CreateApp(tenant.ID, project.ID, "fixture", "", model.AppSpec{
			Image: "registry.example/fixture:stable", Replicas: 1,
		})
		mustNoErr(t, err)
		if tenant.ID == owner.ID {
			ownerAppID = app.ID
		}
	}
	// Reads and writes must agree on the tenant's canonical ID; an empty
	// inventory here would overwrite a real tenant's measured storage.
	repo := s.ImageStorageBilling(" " + owner.ID + "\t")
	if _, ok := any(repo).(*Store); ok {
		t.Fatal("image billing port exposes the unrestricted Store")
	}
	apps, err := repo.Apps()
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(apps) != 1 || apps[0].ID != ownerAppID), "expected only the billed tenant's app, got %#v", apps)
	mustNoErr(t, repo.CommitStorage(3))
	for tenant, want := range map[string]int64{owner.ID: 3, other.ID: 0} {
		summary, err := s.GetTenantBillingSummary(tenant)
		mustNoErr(t, err)
		if got := summary.ManagedCommitted.StorageGibibytes; got != want {
			t.Fatalf("tenant storage = %d GiB, want %d GiB", got, want)
		}
	}
}

func TestImageStorageBillingRefusesBlankTenantWithoutDatabase(t *testing.T) {
	repo := new(Store).ImageStorageBilling(" \t\n")
	_, appsErr := repo.Apps()
	_, operationsErr := repo.RetentionOperations()
	commitErr := repo.CommitStorage(0)
	for action, err := range map[string]error{"apps": appsErr, "operations": operationsErr, "commit": commitErr} {
		testkit.Checkf(t, errors.Is(err, ErrInvalidInput), "%s with a blank tenant: got %v, want ErrInvalidInput", action, err)
	}
}
