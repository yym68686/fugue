package store

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func deployBillingTestApp(t *testing.T, s *Store, tenantID, projectID, name string, spec model.AppSpec) model.App {
	t.Helper()

	app := testkit.Must(s.CreateApp(tenantID, projectID, name, "", spec))(t)

	deploySpec := app.Spec
	op := testkit.Must(s.CreateOperation(model.Operation{TenantID: tenantID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &deploySpec}))(t)

	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperation(op.ID, "/tmp/"+name+".yaml", "done")), "complete deploy operation")

	deployed := testkit.Must(s.GetApp(app.ID))(t)

	return deployed
}

func TestManagedOwnedAppRuntimeDoesNotConsumeBillingOrBlockScale(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "BYO Runtime Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtimeObj, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-vps", model.RuntimeTypeManagedOwned, "", nil))(t)

	appResources := model.DefaultManagedAppResources()
	app := deployBillingTestApp(t, s, tenant.ID, project.ID, "demo", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		Resources: &appResources,
		RuntimeID: runtimeObj.ID,
		Workspace: &model.AppWorkspaceSpec{},
		Postgres:  &model.AppPostgresSpec{Database: "demo"},
	})

	summary := testkit.Must(s.GetTenantBillingSummary(tenant.ID))(t)
	testkit.Requiref(t, summary.ManagedCommitted == (model.BillingResourceSpec{}), "expected managed-owned deployment to stay outside billing, got %+v", summary.ManagedCommitted)

	testkit.NoErr(t, testkit.Err(s.SetTenantBillingBalance(tenant.ID, 0, nil)), "deplete billing balance")

	replicas := 2
	testkit.NoErr(t, testkit.Err(s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeScale, AppID: app.ID, DesiredReplicas: &replicas})), "expected managed-owned scale-up to bypass billing restriction, got")
}

func TestManagedOwnedBackingServiceDoesNotConsumeManagedBilling(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Mixed Runtime Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtimeObj, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-db-vps", model.RuntimeTypeManagedOwned, "", nil))(t)

	appResources := model.DefaultManagedAppResources()
	deployBillingTestApp(t, s, tenant.ID, project.ID, "internal-app", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		Resources: &appResources,
		RuntimeID: "runtime_managed_shared",
		Postgres:  &model.AppPostgresSpec{Database: "demo", RuntimeID: runtimeObj.ID},
	})

	summary := testkit.Must(s.GetTenantBillingSummary(tenant.ID))(t)

	want := model.BillingResourceSpecFromResourceSpec(appResources)
	testkit.Requiref(t, summary.ManagedCommitted == want, "expected managed-owned postgres to stay free, want %+v got %+v", want, summary.ManagedCommitted)
}

func TestManagedSharedBackingServiceStillCountsWhenAppRunsOnManagedOwned(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Mixed Service Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtimeObj, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-app-vps", model.RuntimeTypeManagedOwned, "", nil))(t)
	testkit.NoErr(t, testkit.Err(s.UpdateTenantBilling(tenant.ID, model.DefaultManagedPostgresBillingResources())), "raise billing cap")

	deployBillingTestApp(t, s, tenant.ID, project.ID, "byo-app", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
		Postgres:  &model.AppPostgresSpec{Database: "demo", RuntimeID: "runtime_managed_shared"},
	})

	summary := testkit.Must(s.GetTenantBillingSummary(tenant.ID))(t)

	want := model.DefaultManagedPostgresBillingResources()
	testkit.Requiref(t, summary.ManagedCommitted == want, "expected managed-shared postgres to remain billable, want %+v got %+v", want, summary.ManagedCommitted)
}
