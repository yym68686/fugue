package store

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestQueueTerminalFailureCannotOverwriteClaimOrCancellation(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "fixture")
	project := mustCreateProject(t, s, tenant.ID, "fixture", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "target", "", model.AppSpec{Image: "registry.example/workload:stable", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID})
	mustNoErr(t, err)
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec})
	mustNoErr(t, err)
	op, err = s.GetOperation(op.ID)
	mustNoErr(t, err)
	queue := s.OperationQueue()
	if _, ok, err := queue.TryClaimPendingOperation(op.ID); err != nil || !ok {
		t.Fatalf("claim=%v err=%v", ok, err)
	}
	expectStatus := func(want string) {
		t.Helper()
		if _, wrote, err := queue.FailBeforeClaim(op, "observed missing dependency"); err != nil || wrote {
			t.Fatalf("stale snapshot wrote: %v %v", wrote, err)
		}
		current, err := s.GetOperation(op.ID)
		testkit.Requiref(t, !(err != nil || current.Status != want), "status=%q, want=%q err=%v", current.Status, want, err)
	}
	expectStatus(model.OperationStatusRunning)
	testkit.NoErr(t, testkit.Err(cancelOperationForTest(s, op, "user cancelled")))
	expectStatus(model.OperationStatusCanceled)

	next := testkit.Must(s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec}))(t)
	next = testkit.Must(s.GetOperation(next.ID))(t)
	if failed, wrote, err := queue.FailBeforeClaim(next, "missing dependency"); err != nil || !wrote || failed.Status != model.OperationStatusFailed {
		t.Fatalf("pending snapshot was not failed: %s %v %v", failed.Status, wrote, err)
	}
}
