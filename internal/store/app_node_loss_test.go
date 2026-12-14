package store

import (
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/testkit"
	"testing"
)

func TestAppNodeLossDefaultAndConfigurationSurviveOldClientsAndObservation(t *testing.T) {
	s, app := cpuResizeStoreFixture(t)
	testkit.Require(t, !(app.Spec.NodeLoss == nil || app.Spec.NodeLoss.Mode != model.AppNodeLossWait), "new app did not default to wait")
	desired := *cloneAppSpec(&app.Spec)
	desired.NodeLoss = nil
	op, err := s.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &desired})
	mustNoErr(t, err)
	testkit.Require(t, !(op.DesiredSpec.NodeLoss == nil || op.DesiredSpec.NodeLoss.Mode != model.AppNodeLossWait), "old client reset existing policy")
	testkit.NoErr(t, testkit.Err(queuetest.FailCurrent(s, op.ID, "fixture")))
	observed, err := s.SyncObservedManagedAppBaseline(app.ID, desired, nil)
	testkit.Require(t, !(err != nil || observed.Spec.NodeLoss == nil || observed.Spec.NodeLoss.Mode != model.AppNodeLossWait), "old observed snapshot reset durable policy", err)
	desired.NodeLoss = &model.AppNodeLossPolicy{Mode: model.AppNodeLossLegacy}
	op, err = s.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &desired})
	testkit.Require(t, !(err != nil || op.DesiredSpec.NodeLoss.Mode != model.AppNodeLossLegacy), "explicit legacy request lost", err)
	seconds := int64(123)
	spec := model.AppSpec{NodeLoss: &model.AppNodeLossPolicy{Mode: model.AppNodeLossReplace, TolerationSeconds: &seconds}}
	cloned := cloneAppSpec(&spec)
	*cloned.NodeLoss.TolerationSeconds = 0
	testkit.Require(t, seconds == 123, "cloned operation aliases user policy")
}
