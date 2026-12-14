package api

import (
	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestAppMemoryResizeAutoBypassesFullNodeSurgeWithoutChangingLimits(t *testing.T) {
	for _, scenario := range []string{"full-node", "recent-oom", "failed-target"} {
		t.Run(scenario, func(t *testing.T) {
			t.Setenv("FUGUE_APP_MEMORY_REQUEST_RESIZE_ENABLED", "true")
			t.Setenv("FUGUE_APP_CPU_REQUEST_RESIZE_ENABLED", "false")
			s := newStoreTestDatabase(t, "")
			tenant, _ := s.CreateTenant("Resize Tenant")
			project, _ := s.CreateProject(tenant.ID, "services", "")
			raiseManagedTestCap(t, s, tenant.ID)
			app, err := s.CreateApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/service:one", Ports: []int{8080}, RuntimeID: "runtime_managed_shared", Replicas: 1, Resources: &model.ResourceSpec{CPUMilliCores: 5, MemoryMebibytes: 1024, MemoryLimitMebibytes: 2048}})
			mustNoErr(t, err)
			mustNoErr(t, s.SyncManagedAppObservedStatus(app.ID, "ready", 1, "serving", nil, nil, nil))
			app, _ = s.GetApp(app.ID)
			mustNoErr(t, s.RecordResourceUsageSamples(rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindApp, app.ID, []rightSizingUsageValue{{cpuMilli: 1, memoryMiB: 64}, {cpuMilli: 1, memoryMiB: 64}, {cpuMilli: 1, memoryMiB: 64}}), time.Time{}))
			server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
			alloc, used, free := int64(2000), int64(100), int64(0)
			server.clusterNodeInventoryCache.Set([]clusterNodeSnapshot{{node: model.ClusterNode{Status: "ready", CPU: &model.ClusterNodeCPUStats{AllocatableMilliCores: &alloc, UsedMilliCores: &used}, Memory: &model.ClusterNodeMemoryStats{SchedulableFreeBytes: &free}}}})
			testkit.WantErr(t, testkit.Err(server.autoRightSizingAdmission(app, app.Spec, nil)), "fixture must reject an ordinary surge deployment")
			if scenario == "recent-oom" || scenario == "failed-target" {
				desired := app.Spec.DeepCopy()
				desired.Resources.MemoryMebibytes = 768
				var op model.Operation
				var err error
				if scenario == "failed-target" {
					op, err = s.EnqueueAutomaticResourceSizingRequest(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeAppMemoryResize, RequestedByType: model.ActorTypeSystem, RequestedByID: model.OperationRequestedByRightSizingDownscale, DesiredSpec: &desired}, app.Spec)
				} else {
					op, err = s.EnqueueOOMRightSizingDeploy(app, model.OperationRequestedByOOMRightSizing+"/0123456789abcdef01234567", desired, nil)
				}
				mustNoErr(t, err)
				testkit.NoErr(t, testkit.Err(queuetest.FailCurrent(s, op.ID, "preflight blocked")))
			}
			rec, op, skipped, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
			mustNoErr(t, err)
			if scenario != "full-node" {
				testkit.Require(t, !(!skipped || op != nil), "OOM/backoff guard bypassed", op, skipped)
				return
			}
			testkit.Require(t, !(skipped || op == nil || op.Type != model.OperationTypeAppMemoryResize), "memory downscale required surge capacity", op, skipped)
			testkit.Require(t, !(op.DesiredSpec.Resources.MemoryMebibytes != 768 || op.DesiredSpec.Resources.MemoryLimitMebibytes != 2048 || op.DesiredSpec.Resources.CPUMilliCores != 5 || op.DesiredSpec.Image != app.Spec.Image || rec.App.RequestTarget.MemoryMebibytes >= 768), "in-place resize swallowed unrelated dimensions", op.DesiredSpec.Resources)
			_, duplicate, skipped, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
			testkit.Require(t, !(err != nil || !skipped || duplicate != nil), "parallel scan created a duplicate", duplicate, skipped, err)
		})
	}
}
