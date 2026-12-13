package store

import (
	"errors"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/testkit"
	"reflect"
	"testing"
)

func TestAppMemoryResizeFencesMutationsAndPreservesVerifiedTarget(t *testing.T) {
	s, app := cpuResizeStoreFixture(t)
	desired := app.Spec.DeepCopy()
	desired.Resources.MemoryMebibytes = 96
	desired.Resources.CPUMilliCores = 999
	desired.Resources.MemoryLimitMebibytes = 999
	desired.Image = "registry.example/unrelated:other"
	op, err := s.CreateAppRequestResizeOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeAppMemoryResize, DesiredSpec: &desired}, app.Spec)
	mustNoErr(t, err)
	testkit.Require(t, !(op.DesiredSpec.Resources.CPUMilliCores != 100 || op.DesiredSpec.Resources.MemoryLimitMebibytes != 256 || op.DesiredSpec.Image != app.Spec.Image), "accepted unrelated mutation")
	if _, err := s.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec}); !errors.Is(err, ErrConflict) {
		t.Fatal("concurrent deploy", err)
	}
	if _, err := s.SyncObservedManagedAppBaseline(app.ID, app.Spec, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("observation overwrote active resize", err)
	}
	op, _, err = queuetest.Start(s.OperationQueue(), op)
	mustNoErr(t, err)
	if _, err := s.RequeueManagedOperationGuarded(op, "restart"); !errors.Is(err, ErrConflict) {
		t.Fatal("accepted resize became cancellable", err)
	}
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperationGuarded(op, &app, "", "verified", nil, nil, nil)))
	actual, _ := s.GetApp(app.ID)
	testkit.Require(t, !(actual.Spec.Resources.MemoryMebibytes != 96 || actual.Spec.MemoryRequestTemplateMebibytes == nil || *actual.Spec.MemoryRequestTemplateMebibytes != 128 || !reflect.DeepEqual(actual.Status, app.Status)), "verified target/status lost")
	observed, err := s.SyncObservedManagedAppBaseline(app.ID, app.Spec, nil)
	testkit.Require(t, !(err != nil || observed.Spec.Resources.MemoryMebibytes != 96 || observed.Spec.MemoryRequestTemplateMebibytes == nil), "stale observation reverted verified request", err)
	deploy, err := s.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &observed.Spec})
	testkit.Require(t, !(err != nil || deploy.DesiredSpec.MemoryRequestTemplateMebibytes != nil || deploy.DesiredSpec.Resources.MemoryMebibytes != 96), "normal release did not fold verified memory", err)
}
