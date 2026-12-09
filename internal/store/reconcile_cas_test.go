package store

import (
	"errors"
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
	if _, err := s.CreateOperationForAppSpec(op, strings.Repeat("0", 64)); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale plan accepted: %v", err)
	}
	created := testkit.Must(s.CreateOperationForAppSpec(op, model.AppSpecSHA256(app.Spec)))(t)
	testkit.Require(t, created.ID != "", "missing operation")
	current := testkit.Must(s.GetApp(app.ID))(t)
	if _, err := s.CreateOperationForAppSpec(op, model.AppSpecSHA256(current.Spec)); !errors.Is(err, ErrConflict) {
		t.Fatalf("active operation was not protected: %v", err)
	}
}
