package store

import (
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/operationcancel"
	"fugue/internal/testkit"
)

func cancelOperationForTest(s *Store, op model.Operation, reason string) (model.Operation, error) {
	return s.OperationCancellation(model.Principal{TenantID: op.TenantID, Scopes: map[string]struct{}{"app.write": {}}}).Cancel(op.ID, reason)
}

func TestCancelOperationOnlyCancelsPendingOperationsOrRunningDeploys(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Cancel Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "example/demo:latest", Replicas: 1, RuntimeID: runtimeObj.ID})
	mustNoErr(t, err)
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeMigrate, TargetRuntimeID: runtimeObj.ID})
	mustNoErr(t, err)
	for _, actor := range []model.Principal{
		{TenantID: tenant.ID},
		{TenantID: "other-tenant", Scopes: map[string]struct{}{"app.write": {}}},
		{TenantID: tenant.ID, ProjectID: "other-project", Scopes: map[string]struct{}{"project.write": {}}},
	} {
		if _, err := s.OperationCancellation(actor).Cancel(op.ID, "not authorized"); !errors.Is(err, operationcancel.ErrNotVisible) {
			t.Fatalf("expected scope rejection, got %v", err)
		}
	}
	if wrote, err := s.OperationQueue().CancelSupersededDeploy(op.ID, "not a deploy"); err != nil || wrote {
		t.Fatalf("queue cancellation touched a migration: %v %v", wrote, err)
	}
	current, err := s.GetOperation(op.ID)
	testkit.Requiref(t, !(err != nil || current.Status != model.OperationStatusPending), "unauthorized call changed the operation: %v %+v", err, current)
	owner := model.Principal{TenantID: tenant.ID, ProjectID: project.ID, Scopes: map[string]struct{}{"project.write": {}}}
	canceled, err := s.OperationCancellation(owner).Cancel(op.ID, "operator canceled before execution")
	mustNoErr(t, err)
	testkit.Requiref(t, !(canceled.Status != model.OperationStatusCanceled || canceled.CompletedAt == nil), "unexpected canceled operation: %+v", canceled)
	if _, err := cancelOperationForTest(s, op, "retry"); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected terminal cancel retry conflict, got %v", err)
	}

	running, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, TargetRuntimeID: runtimeObj.ID, DesiredSpec: &app.Spec})
	mustNoErr(t, err)
	if _, _, err := s.TryClaimPendingOperation(running.ID); err != nil {
		t.Fatalf("claim second operation: %v", err)
	}
	if canceledRunning, err := cancelOperationForTest(s, running, "deploy superseded"); err != nil || canceledRunning.Status != model.OperationStatusCanceled {
		t.Fatalf("expected running deploy cancellation, got op=%+v err=%v", canceledRunning, err)
	}
}
