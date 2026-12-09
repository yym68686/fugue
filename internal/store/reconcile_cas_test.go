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
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "example/demo:latest", Replicas: 1, RuntimeID: runtime.ID})
	mustNoErr(t, err)
	spec := app.Spec
	spec.RestartToken = "restart-test"
	op := model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &spec}
	if _, err := s.CreateOperationForAppSpec(op, strings.Repeat("0", 64)); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale plan accepted: %v", err)
	}
	created, err := s.CreateOperationForAppSpec(op, model.AppSpecSHA256(app.Spec))
	mustNoErr(t, err)
	testkit.Require(t, created.ID != "", "missing operation")
	current, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	if _, err := s.CreateOperationForAppSpec(op, model.AppSpecSHA256(current.Spec)); !errors.Is(err, ErrConflict) {
		t.Fatalf("active operation was not protected: %v", err)
	}
}
