package controller

import (
	"context"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
	"io"
	"log"
	"testing"
)

func TestConstraintPolicyCompletesWithoutKubernetesOrImageAvailability(t *testing.T) {
	st, app, _, pending := newQueuedSafeRolloutTestState(t)
	testkit.NoErr(t, testkit.Err(cancelFixtureOperation(st, pending, "fixture pending code release")))
	app, err := st.GetApp(app.ID)
	mustNoErr(t, err)
	desired := cloneControllerAppSpec(&app.Spec)
	desired.Continuity.ZeroDowntime.Gate = &model.AppReleaseGatePolicy{LatencyCohortModel: true}
	op, err := st.CreateOperation(model.Operation{AppID: app.ID, TenantID: app.TenantID, Type: model.OperationTypeDeploy, DesiredSpec: desired, ExecutionMode: model.ExecutionModeManaged})
	mustNoErr(t, err)
	op, claimed, err := queuetest.Start(st.OperationQueue(), op)
	testkit.Require(t, !(err != nil || !claimed), err)
	// KubectlApply is on and there is no usable Kubernetes configuration or
	// registry inspector. A constraint edit must not enter either dependency.
	s := &Service{Store: st, Config: config.ControllerConfig{KubectlApply: true}, Renderer: runtime.Renderer{BaseDir: t.TempDir()}, Logger: log.New(io.Discard, "", 0)}
	mustNoErr(t, s.executeManagedOperation(context.Background(), op))
	stored, err := st.GetApp(app.ID)
	testkit.Require(t, !(err != nil || !stored.Spec.Continuity.ZeroDowntime.Gate.LatencyCohortModel), "policy absent", err)
	testkit.Require(t, !(stored.Status.Phase != app.Status.Phase || stored.Status.CurrentReplicas != app.Status.CurrentReplicas), "policy claimed workload ready")
}
