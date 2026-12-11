package api

import (
	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestAppCPUResizeAutoQueuesWithoutRollingCapacityOrBuildSource(t *testing.T) {
	t.Setenv("FUGUE_APP_CPU_REQUEST_RESIZE_ENABLED", "true")
	t.Setenv("FUGUE_APP_MEMORY_REQUEST_RESIZE_ENABLED", "false")
	s := newStoreTestDatabase(t, "")
	tenant, _ := s.CreateTenant("Resize Tenant")
	project, _ := s.CreateProject(tenant.ID, "services", "")
	raiseManagedTestCap(t, s, tenant.ID)
	app, err := s.CreateApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/service:one", RuntimeID: "runtime_managed_shared", Replicas: 1, Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 512, MemoryLimitMebibytes: 1024}})
	mustNoErr(t, err)
	mustNoErr(t, s.SyncManagedAppObservedStatus(app.ID, "ready", 1, "serving", nil, nil, nil))
	app, _ = s.GetApp(app.ID)
	mustNoErr(t, s.RecordResourceUsageSamples(rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindApp, app.ID, []rightSizingUsageValue{{cpuMilli: 20, memoryMiB: 64}, {cpuMilli: 25, memoryMiB: 64}, {cpuMilli: 30, memoryMiB: 64}}), time.Time{}))
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	rec, op, skipped, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
	testkit.Require(t, !(err != nil || skipped || op == nil || op.Type != model.OperationTypeAppCPUResize), "CPU request depended on rolling capacity/image/source", op, skipped, err)
	testkit.Require(t, !(op.DesiredSpec.Resources.MemoryMebibytes != 512 || rec.App.RequestTarget.MemoryMebibytes == 512), "independent memory suggestion was lost or prematurely applied")
	_, duplicate, skipped, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
	testkit.Require(t, !(err != nil || !skipped || duplicate != nil), "concurrent scan bypassed operation serialization", duplicate, skipped, err)
}

func TestAutoRightSizingHandlesZeroMemoryAndZeroReplicaAppsWithoutInvalidInput(t *testing.T) {
	t.Setenv("FUGUE_APP_CPU_REQUEST_RESIZE_ENABLED", "true")
	t.Setenv("FUGUE_APP_MEMORY_REQUEST_RESIZE_ENABLED", "true")
	s := newStoreTestDatabase(t, "")
	tenant, _ := s.CreateTenant("Resize Tenant")
	project, _ := s.CreateProject(tenant.ID, "services", "")
	raiseManagedTestCap(t, s, tenant.ID)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	cpuOnlyApp, err := s.CreateApp(tenant.ID, project.ID, "cpu-only", "", model.AppSpec{Image: "registry.example/service:one", RuntimeID: "runtime_managed_shared", Replicas: 1, Resources: &model.ResourceSpec{CPUMilliCores: 25}})
	mustNoErr(t, err)
	mustNoErr(t, s.SyncManagedAppObservedStatus(cpuOnlyApp.ID, "ready", 1, "serving", nil, nil, nil))
	cpuOnlyApp, _ = s.GetApp(cpuOnlyApp.ID)
	mustNoErr(t, s.RecordResourceUsageSamples(rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindApp, cpuOnlyApp.ID, []rightSizingUsageValue{{cpuMilli: 25, memoryMiB: 64}, {cpuMilli: 25, memoryMiB: 64}, {cpuMilli: 25, memoryMiB: 64}}), time.Time{}))
	_, _, _, err = server.applyAutoAppRightSizingRecommendation(cpuOnlyApp, 24, 3)
	mustNoErr(t, err)

	scaledZeroApp, err := s.CreateApp(tenant.ID, project.ID, "scaled-zero", "", model.AppSpec{Image: "registry.example/service:one", RuntimeID: "runtime_managed_shared", Replicas: 1, Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 256}})
	mustNoErr(t, err)
	mustNoErr(t, s.SyncManagedAppObservedStatus(scaledZeroApp.ID, "ready", 0, "stopped", nil, nil, nil))
	scaledZeroApp, _ = s.GetApp(scaledZeroApp.ID)
	scaledZeroApp.Spec.Replicas = 0
	mustNoErr(t, s.RecordResourceUsageSamples(rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindApp, scaledZeroApp.ID, []rightSizingUsageValue{{cpuMilli: 20, memoryMiB: 64}, {cpuMilli: 20, memoryMiB: 64}, {cpuMilli: 20, memoryMiB: 64}}), time.Time{}))
	_, _, _, err = server.applyAutoAppRightSizingRecommendation(scaledZeroApp, 24, 3)
	mustNoErr(t, err)
}
