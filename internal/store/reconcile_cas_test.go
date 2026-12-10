package store

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"strings"
	"testing"
)

func TestReconcileSpecPreconditionAndActiveOperationAreAtomic(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant, _ := s.CreateTenant("Reconcile Tenant")
	project, _ := s.CreateProject(tenant.ID, "apps", "")
	runtime, _, _ := s.CreateRuntime(tenant.ID, "runtime", model.RuntimeTypeManagedOwned, "", nil)
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "example/demo:latest", Replicas: 1, RuntimeID: runtime.ID}))(t)
	spec := app.Spec
	spec.RestartToken = "restart-test"
	op := model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &spec}
	testkit.ErrIs(t, testkit.Err(s.CreateOperationForAppSpec(op, strings.Repeat("0", 64))), ErrConflict, "stale plan accepted")
	created := testkit.Must(s.CreateOperationForAppSpec(op, model.AppSpecSHA256(app.Spec)))(t)
	testkit.Require(t, created.ID != "", "missing operation")
	current := testkit.Must(s.GetApp(app.ID))(t)
	testkit.ErrIs(t, testkit.Err(s.CreateOperationForAppSpec(op, model.AppSpecSHA256(current.Spec))), ErrConflict, "active operation was not protected")
}
