package store

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func deployBillingTestApp(t *testing.T, s *Store, tenantID, projectID, name string, spec model.AppSpec) model.App {
	t.Helper()

	app, err := s.CreateApp(tenantID, projectID, name, "", spec)
	mustNoErr(t, err)

	deploySpec := app.Spec
	op, err := s.CreateOperation(model.Operation{
		TenantID:    tenantID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &deploySpec,
	})
	mustNoErr(t, err)

	if _, err := s.CompleteManagedOperation(op.ID, "/tmp/"+name+".yaml", "done"); err != nil {
		t.Fatalf("complete deploy operation: %v", err)
	}

	deployed, err := s.GetApp(app.ID)
	mustNoErr(t, err)

	return deployed
}

func TestManagedOwnedAppRuntimeDoesNotConsumeBillingOrBlockScale(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "BYO Runtime Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "tenant-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)

	appResources := model.DefaultManagedAppResources()
	app := deployBillingTestApp(t, s, tenant.ID, project.ID, "demo", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		Resources: &appResources,
		RuntimeID: runtimeObj.ID,
		Workspace: &model.AppWorkspaceSpec{},
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
		},
	})

	summary, err := s.GetTenantBillingSummary(tenant.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, summary.ManagedCommitted == (model.BillingResourceSpec{}), "expected managed-owned deployment to stay outside billing, got %+v", summary.ManagedCommitted)

	if _, err := s.SetTenantBillingBalance(tenant.ID, 0, nil); err != nil {
		t.Fatalf("deplete billing balance: %v", err)
	}

	replicas := 2
	if _, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeScale,
		AppID:           app.ID,
		DesiredReplicas: &replicas,
	}); err != nil {
		t.Fatalf("expected managed-owned scale-up to bypass billing restriction, got %v", err)
	}
}

func TestManagedOwnedBackingServiceDoesNotConsumeManagedBilling(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Mixed Runtime Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "tenant-db-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)

	appResources := model.DefaultManagedAppResources()
	deployBillingTestApp(t, s, tenant.ID, project.ID, "internal-app", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		Resources: &appResources,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database:  "demo",
			RuntimeID: runtimeObj.ID,
		},
	})

	summary, err := s.GetTenantBillingSummary(tenant.ID)
	mustNoErr(t, err)

	want := model.BillingResourceSpecFromResourceSpec(appResources)
	testkit.Requiref(t, summary.ManagedCommitted == want, "expected managed-owned postgres to stay free, want %+v got %+v", want, summary.ManagedCommitted)
}

func TestManagedSharedBackingServiceStillCountsWhenAppRunsOnManagedOwned(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Mixed Service Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "tenant-app-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	if _, err := s.UpdateTenantBilling(tenant.ID, model.DefaultManagedPostgresBillingResources()); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}

	deployBillingTestApp(t, s, tenant.ID, project.ID, "byo-app", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
		Postgres: &model.AppPostgresSpec{
			Database:  "demo",
			RuntimeID: "runtime_managed_shared",
		},
	})

	summary, err := s.GetTenantBillingSummary(tenant.ID)
	mustNoErr(t, err)

	want := model.DefaultManagedPostgresBillingResources()
	testkit.Requiref(t, summary.ManagedCommitted == want, "expected managed-shared postgres to remain billable, want %+v got %+v", want, summary.ManagedCommitted)
}
