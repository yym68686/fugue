package controller

import (
	"context"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/runtime"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
	"io"
	"log"
	"testing"
)

func TestScaleImagePrerequisiteWaitsWithoutFailingOrChangingStableState(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		current int
		desired int
		pending bool
		hardErr bool
	}{{"start after offline move", 0, 1, true, false}, {"scale up", 1, 2, true, false}, {"stop with unavailable cache", 1, 0, false, false}, {"ordinary inspection failure", 0, 1, true, true}} {
		t.Run(test.name, func(t *testing.T) {
			st := newStoreTestDatabase(t, "")
			tenant := mustCreateTenant(t, st, "Scale Image Tenant")
			project := mustCreateProject(t, st, tenant.ID, "applications", "")
			rt, _, err := st.CreateRuntime(tenant.ID, "destination", model.RuntimeTypeManagedOwned, "", nil)
			mustNoErr(t, err)
			app, err := st.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "sample", "", model.AppSpec{RuntimeID: rt.ID, Image: "registry.example/app:stable", Replicas: 1}, model.AppSource{Type: model.AppSourceTypeDockerImage, ResolvedImageRef: "registry.example/app:stable"})
			mustNoErr(t, err)
			if test.current == 0 {
				zero := 0
				stopped := testkit.Must(st.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeScale, DesiredReplicas: &zero}))(t)
				testkit.NoErr(t, testkit.Err(storetest.Complete(st, stopped.ID, "", "fixture stopped after offline placement")))
			}
			op, err := st.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeScale, DesiredReplicas: &test.desired})
			mustNoErr(t, err)
			op, found, err := queuetest.Start(st.OperationQueue(), op)
			testkit.Require(t, !(err != nil || !found), "claim scale", err)
			available, calls := false, 0
			svc := &Service{Store: st, Renderer: runtime.Renderer{BaseDir: t.TempDir()}, Logger: log.New(io.Discard, "", 0),
				inspectManagedImage: func(context.Context, string) (bool, map[string]int64, error) {
					calls++
					testkit.Require(t, test.pending, "stop must not depend on an image cache")
					if test.hardErr {
						return false, nil, errors.New("invalid cache manifest")
					}
					if !available {
						return false, nil, fmt.Errorf("%w: destination copy in progress", errDeployImageReplicationPending)
					}
					return true, nil, nil
				},
			}
			if test.hardErr {
				mustNoErr(t, svc.handleClaimedOperation(context.Background(), op))
				failed, err := st.GetOperation(op.ID)
				testkit.Require(t, !(err != nil || failed.Status != model.OperationStatusFailed), "ordinary image inspection failure was incorrectly retried", err)
				stable, err := st.GetApp(app.ID)
				testkit.Require(t, !(err != nil || stable.Spec.Replicas != test.current), "hard image failure changed stable replicas", err)
				return
			}
			err = svc.executeManagedOperation(context.Background(), op)
			if test.pending {
				testkit.Requiref(t, !(!errors.Is(err, errOperationNoLongerActive) || calls == 0), "expected asynchronous wait before apply, calls=%d err=%v", calls, err)
				waiting, err := st.GetOperation(op.ID)
				if err != nil || !model.OperationWaitingForImageReplication(waiting) {
					t.Fatalf("scale must remain retryable, status=%s err=%v", waiting.Status, err)
				}
				stable, err := st.GetApp(app.ID)
				testkit.Require(t, !(err != nil || stable.Spec.Replicas != test.current || stable.Spec.RuntimeID != rt.ID || stable.Spec.Image != app.Spec.Image), "pending cache changed stable application configuration", err)
				available = true
				op, found, err = queuetest.Start(st.OperationQueue(), waiting)
				testkit.Require(t, !(err != nil || !found), "reclaim same scale operation", err)
				mustNoErr(t, svc.executeManagedOperation(context.Background(), op))
			} else if err != nil {
				t.Fatal("stop with unavailable image cache", err)
			}
			completed, err := st.GetOperation(op.ID)
			testkit.Requiref(t, !(err != nil || completed.Status != model.OperationStatusCompleted), "scale did not finish: status=%s err=%v", completed.Status, err)
			stable, err := st.GetApp(app.ID)
			testkit.Require(t, !(err != nil || stable.Spec.Replicas != test.desired || stable.Spec.RuntimeID != rt.ID), "scale completion did not preserve placement", err)
		})
	}
}
