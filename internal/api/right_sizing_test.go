package api

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestAppResourceRecommendationIgnoresLegacyAggregateSamples(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Right Sizing Samples")
	now := time.Now().UTC()
	legacyCPU := int64(800)
	perReplicaCPUOne := int64(40)
	perReplicaCPUTwo := int64(50)
	if err := stateStore.RecordResourceUsageSamples([]model.ResourceUsageSample{
		{TenantID: tenant.ID, TargetKind: model.ClusterNodeWorkloadKindApp, TargetID: "app_a", ObservedAt: now.Add(-3 * time.Minute), CPUMilliCores: &legacyCPU},
		{TenantID: tenant.ID, TargetKind: rightSizingSampleTargetKindAppV1, TargetID: "app_a", ObservedAt: now.Add(-2 * time.Minute), CPUMilliCores: &perReplicaCPUOne},
		{TenantID: tenant.ID, TargetKind: rightSizingSampleTargetKindAppV1, TargetID: "app_a", ObservedAt: now.Add(-time.Minute), CPUMilliCores: &perReplicaCPUTwo},
	}, time.Time{}); err != nil {
		t.Fatalf("record samples: %v", err)
	}

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	recommendation, err := server.appResourceRecommendation(model.App{
		ID:       "app_a",
		TenantID: tenant.ID,
		Name:     "demo",
		Spec: model.AppSpec{
			Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 128},
		},
	}, 24, 2)
	mustNoErr(t, err)
	if recommendation.App.SampleCount != 2 || !recommendation.App.Ready || recommendation.App.Recommended == nil {
		t.Fatalf("expected two ready per-replica samples, got %+v", recommendation.App)
	}
	if got := recommendation.App.Recommended.CPUMilliCores; got != 75 {
		t.Fatalf("expected legacy aggregate sample to be ignored and CPU recommendation 75m, got %dm", got)
	}
}

func TestApplyAppRightSizingRecommendationQueuesDeployForAppAndPostgres(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Right Size Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	raiseManagedTestCap(t, stateStore, tenant.ID)

	app, err := stateStore.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Resources: &model.ResourceSpec{
			CPUMilliCores:   500,
			MemoryMebibytes: 512,
		},
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
			Resources: &model.ResourceSpec{
				CPUMilliCores:   250,
				MemoryMebibytes: 512,
			},
		},
	})
	mustNoErr(t, err)
	if len(app.BackingServices) != 1 {
		t.Fatalf("expected one backing service, got %+v", app.BackingServices)
	}
	postgresService := app.BackingServices[0]
	samples := rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindApp, app.ID, []rightSizingUsageValue{
		{cpuMilli: 20, memoryMiB: 64},
		{cpuMilli: 30, memoryMiB: 80},
		{cpuMilli: 50, memoryMiB: 100},
	})
	samples = append(samples, rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindBackingService, postgresService.ID, []rightSizingUsageValue{
		{cpuMilli: 30, memoryMiB: 100},
		{cpuMilli: 40, memoryMiB: 120},
		{cpuMilli: 60, memoryMiB: 150},
	})...)
	mustNoErr(t, stateStore.RecordResourceUsageSamples(samples, time.Time{}))

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	recommendation, op, alreadyCurrent, err := server.applyAppRightSizingRecommendation(context.Background(), app, 24, 3, model.ActorTypeAPIKey, "test-key")
	mustNoErr(t, err)
	testkit.Require(t, !alreadyCurrent, "expected recommendation to queue a deploy")
	testkit.Requiref(t, !(op == nil || op.DesiredSpec == nil), "expected deploy operation with desired spec, got %+v", op)
	testkit.Requiref(t, !(!recommendation.App.Ready || len(recommendation.BackingServices) != 1 || !recommendation.BackingServices[0].Ready), "expected ready app and postgres recommendations, got %+v", recommendation)

	if got := op.DesiredSpec.Resources; got == nil || got.CPUMilliCores != 30 || got.MemoryMebibytes != 128 || got.MemoryLimitMebibytes != 256 {
		t.Fatalf("unexpected app desired resources: %+v", got)
	}
	if op.DesiredSpec.Postgres == nil || op.DesiredSpec.Postgres.Resources == nil {
		t.Fatalf("expected postgres desired resources, got %+v", op.DesiredSpec.Postgres)
	}
	postgresResources := op.DesiredSpec.Postgres.Resources
	testkit.Requiref(t, !(postgresResources.CPUMilliCores != 60 || postgresResources.CPULimitMilliCores != 0), "unexpected postgres CPU recommendation: %+v", postgresResources)
	testkit.Requiref(t, !(postgresResources.MemoryMebibytes != 256 || postgresResources.MemoryLimitMebibytes != 384), "unexpected postgres memory recommendation: %+v", postgresResources)
}

func TestAutoRightSizingQueuesSafeDownscaleWithoutPostgres(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Auto Right Size Down Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	raiseManagedTestCap(t, stateStore, tenant.ID)

	app, err := stateStore.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Resources: &model.ResourceSpec{
			CPUMilliCores:        500,
			MemoryMebibytes:      512,
			MemoryLimitMebibytes: 1024,
		},
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
			Resources: &model.ResourceSpec{
				CPUMilliCores:        250,
				MemoryMebibytes:      512,
				MemoryLimitMebibytes: 768,
			},
		},
	})
	mustNoErr(t, err)
	postgresService := app.BackingServices[0]
	mustNoErr(t, stateStore.SyncManagedAppObservedStatus(app.ID, "ready", 1, "serving", nil, nil, nil))
	app, _ = stateStore.GetApp(app.ID)
	samples := rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindApp, app.ID, []rightSizingUsageValue{
		{cpuMilli: 20, memoryMiB: 64},
		{cpuMilli: 30, memoryMiB: 80},
		{cpuMilli: 50, memoryMiB: 100},
	})
	samples = append(samples, rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindBackingService, postgresService.ID, []rightSizingUsageValue{
		{cpuMilli: 500, memoryMiB: 768},
		{cpuMilli: 600, memoryMiB: 800},
		{cpuMilli: 700, memoryMiB: 832},
	})...)
	mustNoErr(t, stateStore.RecordResourceUsageSamples(samples, time.Time{}))

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	recommendation, op, alreadyCurrent, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
	mustNoErr(t, err)
	testkit.Requiref(t, !(alreadyCurrent || op == nil || op.DesiredSpec == nil), "expected auto right-sizing to queue safe downscale, already_current=%v op=%+v", alreadyCurrent, op)
	if got := op.RequestedByID; got != rightSizingAutoDownscaleRequestedByID {
		t.Fatalf("expected downscale requester %q, got %q", rightSizingAutoDownscaleRequestedByID, got)
	}
	resources := op.DesiredSpec.Resources
	testkit.Require(t, resources != nil, "expected desired app resources")
	testkit.Requiref(t, !(op.Type != model.OperationTypeAppMemoryResize || resources.CPUMilliCores != 500 || resources.MemoryMebibytes != 384 || resources.MemoryLimitMebibytes != 1024), "expected memory-first request-only downscale below creation default, got %+v", resources)
	testkit.Requiref(t, reflect.DeepEqual(op.DesiredSpec.Postgres, app.Spec.Postgres), "request-only resizing must preserve postgres resources, got %+v", op.DesiredSpec.Postgres)
	testkit.Requiref(t, !(!recommendation.App.Ready || len(recommendation.BackingServices) != 1 || !recommendation.BackingServices[0].Ready), "expected ready app and postgres recommendations, got %+v", recommendation)
	operations, err := stateStore.ListOperationsByApp(tenant.ID, false, app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(operations) == 1, "expected one auto deploy operation, got %+v", operations)
}

func TestAutoRightSizingActiveDeployReturnsBenignSkip(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Auto Right Size Active Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	raiseManagedTestCap(t, stateStore, tenant.ID)

	app, err := stateStore.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Resources: &model.ResourceSpec{
			CPUMilliCores:        500,
			MemoryMebibytes:      512,
			MemoryLimitMebibytes: 1024,
		},
	})
	mustNoErr(t, err)
	desired := app.Spec
	desired.Resources = &model.ResourceSpec{CPUMilliCores: 375, MemoryMebibytes: 512, MemoryLimitMebibytes: 1024}
	activeOp, outcome, err := stateStore.CreateAutoscalingDeployOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeSystem,
		RequestedByID:   model.OperationRequestedByRightSizingDownscale,
		AppID:           app.ID,
		DesiredSpec:     &desired,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, outcome.Decision == store.AutoscalingDeployDecisionQueued, "expected active operation queued, outcome=%+v", outcome)
	samples := rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindApp, app.ID, []rightSizingUsageValue{
		{cpuMilli: 20, memoryMiB: 64},
		{cpuMilli: 30, memoryMiB: 80},
		{cpuMilli: 50, memoryMiB: 100},
	})
	mustNoErr(t, stateStore.RecordResourceUsageSamples(samples, time.Time{}))

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	_, op, alreadyCurrent, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!alreadyCurrent || op != nil), "expected active deploy benign skip, already_current=%v op=%+v", alreadyCurrent, op)
	operations, err := stateStore.ListOperationsByApp(tenant.ID, false, app.ID)
	mustNoErr(t, err)
	if len(operations) != 1 || operations[0].ID != activeOp.ID {
		t.Fatalf("expected only active operation %s, got %+v", activeOp.ID, operations)
	}
}

func TestAutoRightSizingAlreadyCurrentReturnsBenignSkipWithoutOperation(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Auto Right Size Noop Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	raiseManagedTestCap(t, stateStore, tenant.ID)

	source := model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         "ghcr.io/example/demo:latest",
		ResolvedImageRef: "ghcr.io/example/demo:latest",
	}
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Resources: &model.ResourceSpec{
			CPUMilliCores:        500,
			MemoryMebibytes:      512,
			MemoryLimitMebibytes: 1024,
		},
	}, source)
	mustNoErr(t, err)
	samples := rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindApp, app.ID, []rightSizingUsageValue{
		{cpuMilli: 20, memoryMiB: 64},
		{cpuMilli: 30, memoryMiB: 80},
		{cpuMilli: 50, memoryMiB: 100},
	})
	mustNoErr(t, stateStore.RecordResourceUsageSamples(samples, time.Time{}))

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	mustNoErr(t, stateStore.SyncManagedAppObservedStatus(app.ID, "ready", 1, "serving", nil, nil, nil))
	app, _ = stateStore.GetApp(app.ID)
	_, first, alreadyCurrent, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
	mustNoErr(t, err)
	testkit.Requiref(t, !(alreadyCurrent || first == nil), "expected first recommendation to queue operation, already_current=%v op=%+v", alreadyCurrent, first)
	if _, err := stateStore.CompleteManagedOperation(first.ID, "/tmp/demo.yaml", "autoscaling applied"); err != nil {
		t.Fatalf("complete first autoscaling operation: %v", err)
	}

	_, duplicate, alreadyCurrent, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!alreadyCurrent || duplicate != nil), "expected already-current benign skip, already_current=%v op=%+v", alreadyCurrent, duplicate)
	operations, err := stateStore.ListOperationsByApp(tenant.ID, false, app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(operations) == 1, "expected no duplicate operation after already-current skip, got %+v", operations)
}

func TestAutoRightSizingRecentOOMPreservesMemoryButAllowsCPURequestDownscale(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Auto Right Size OOM Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	raiseManagedTestCap(t, stateStore, tenant.ID)

	app, err := stateStore.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Resources: &model.ResourceSpec{
			CPUMilliCores:        1000,
			MemoryMebibytes:      2048,
			MemoryLimitMebibytes: 4096,
		},
	})
	mustNoErr(t, err)
	mustNoErr(t, stateStore.SyncManagedAppObservedStatus(app.ID, "ready", 1, "serving", nil, nil, nil))
	app, _ = stateStore.GetApp(app.ID)
	oomOp, err := stateStore.EnqueueOOMRightSizingDeploy(app, model.OperationRequestedByOOMRightSizing+"/0123456789abcdef01234567", app.Spec, nil)
	mustNoErr(t, err)
	if _, err := stateStore.CompleteManagedOperation(oomOp.ID, "", "oom right-sizing complete"); err != nil {
		t.Fatalf("complete oom operation: %v", err)
	}

	samples := rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindApp, app.ID, []rightSizingUsageValue{
		{cpuMilli: 80, memoryMiB: 256},
		{cpuMilli: 90, memoryMiB: 320},
		{cpuMilli: 100, memoryMiB: 384},
	})
	mustNoErr(t, stateStore.RecordResourceUsageSamples(samples, time.Time{}))

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	_, op, alreadyCurrent, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
	mustNoErr(t, err)
	testkit.Requiref(t, !(alreadyCurrent || op == nil || op.DesiredSpec == nil || op.DesiredSpec.Resources == nil), "expected recent OOM to preserve memory while queuing CPU request downscale, already_current=%v op=%+v", alreadyCurrent, op)
	if got := op.DesiredSpec.Resources; got.CPUMilliCores != 90 || got.MemoryMebibytes != 2048 || got.MemoryLimitMebibytes != 4096 {
		t.Fatalf("expected CPU-only request downscale with OOM memory preserved, got %+v", got)
	}
	operations, err := stateStore.ListOperationsByApp(tenant.ID, false, app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(operations) == 2, "expected prior OOM operation and CPU-only downscale, got %+v", operations)
}

func TestAutoRightSizingQueuesMaterialAppIncreaseWithoutPostgres(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Auto Right Size Up Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	raiseManagedTestCap(t, stateStore, tenant.ID)

	app, err := stateStore.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Resources: &model.ResourceSpec{
			CPUMilliCores:        100,
			MemoryMebibytes:      128,
			MemoryLimitMebibytes: 256,
		},
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
			Resources: &model.ResourceSpec{
				CPUMilliCores:        250,
				MemoryMebibytes:      512,
				MemoryLimitMebibytes: 768,
			},
		},
	})
	mustNoErr(t, err)
	postgresService := app.BackingServices[0]
	samples := rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindApp, app.ID, []rightSizingUsageValue{
		{cpuMilli: 160, memoryMiB: 300},
		{cpuMilli: 180, memoryMiB: 320},
		{cpuMilli: 200, memoryMiB: 400},
	})
	samples = append(samples, rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindBackingService, postgresService.ID, []rightSizingUsageValue{
		{cpuMilli: 500, memoryMiB: 768},
		{cpuMilli: 600, memoryMiB: 800},
		{cpuMilli: 700, memoryMiB: 832},
	})...)
	mustNoErr(t, stateStore.RecordResourceUsageSamples(samples, time.Time{}))

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	_, op, alreadyCurrent, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
	mustNoErr(t, err)
	testkit.Requiref(t, !(alreadyCurrent || op == nil || op.DesiredSpec == nil), "expected material app increase to queue deploy, already_current=%v op=%+v", alreadyCurrent, op)
	if got := op.RequestedByID; got != rightSizingAutoApplyRequestedByID {
		t.Fatalf("expected auto right-sizing requester %q, got %q", rightSizingAutoApplyRequestedByID, got)
	}
	if op.DesiredSpec.Postgres != nil {
		t.Fatalf("auto right-sizing must not mutate postgres resources, got %+v", op.DesiredSpec.Postgres)
	}
	resources := op.DesiredSpec.Resources
	testkit.Requiref(t, !(resources == nil || resources.CPUMilliCores <= 100 || resources.MemoryMebibytes <= 128), "expected app resources to increase, got %+v", resources)
}

func TestAutoRightSizingAdmissionBlocksUnsupportedRWO(t *testing.T) {
	desired := model.AppSpec{
		Ports:     []int{8080},
		Replicas:  1,
		Workspace: &model.AppWorkspaceSpec{StorageClassName: model.AppStorageClassFugueWorkspaceRWO},
	}
	reason, err := (&Server{}).autoRightSizingAdmission(model.App{}, desired, nil)
	mustNoErr(t, err)
	testkit.Requiref(t, strings.Contains(reason, "requires in-place resource changes"), "expected in-place resource change requirement, got %q", reason)
}

func TestAutoRightSizingAdmissionRequiresInPlaceForMountableRWO(t *testing.T) {
	desired := model.AppSpec{
		Ports: []int{8080}, Replicas: 1,
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mode:             model.AppPersistentStorageModeMovableRWO,
			StorageClassName: model.AppStorageClassFugueLonghornRWO,
			Mounts:           []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/work"}},
		},
	}
	for _, policy := range []string{"", model.AppStorageWriterPolicyExclusive} {
		desired.PersistentStorage.WriterPolicy = policy
		reason, err := (&Server{}).autoRightSizingAdmission(model.App{}, desired, nil)
		testkit.Requiref(t, !(err != nil || reason != "persistent single-writer storage requires in-place resource changes"), "policy %q allowed a replacement resize: reason=%q err=%v", policy, reason, err)
	}
	desired.PersistentStorage.WriterPolicy = model.AppStorageWriterPolicyAllowOverlap
	if reason, err := (&Server{}).autoRightSizingAdmission(model.App{}, desired, nil); err != nil || reason != "" {
		t.Fatalf("explicit supported overlap should reach normal surge admission: reason=%q err=%v", reason, err)
	}
}

func TestAutoRightSizingAdmissionAllowsSharedRWX(t *testing.T) {
	desired := model.AppSpec{
		Ports:    []int{8080},
		Replicas: 1,
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mode:             model.AppPersistentStorageModeSharedProjectRWX,
			StorageClassName: model.AppStorageClassFugueWorkspaceRWO,
			Mounts:           []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}},
		},
	}
	reason, err := (&Server{}).autoRightSizingAdmission(model.App{}, desired, nil)
	testkit.Requiref(t, !(err != nil || reason != ""), "expected shared RWX admission to pass, reason=%q err=%v", reason, err)
}

func TestAutoRightSizingAdmissionBlocksInsufficientActualCPUHeadroom(t *testing.T) {
	server := &Server{
		clusterNodeInventoryCache: newClusterInventory(time.Minute, nil),
		newClusterNodeClient: func() (*clusterNodeClient, error) {
			return nil, errors.New("cached inventory should be used")
		},
	}
	allocatableCPU, usedCPU, freeMemory := int64(1000), int64(800), int64(512*1024*1024)
	server.clusterNodeInventoryCache.Set([]clusterNodeSnapshot{{
		node: model.ClusterNode{
			Status: "ready",
			CPU: &model.ClusterNodeCPUStats{
				AllocatableMilliCores: &allocatableCPU,
				UsedMilliCores:        &usedCPU,
			},
			Memory: &model.ClusterNodeMemoryStats{SchedulableFreeBytes: &freeMemory},
		},
	}})
	desired := model.AppSpec{
		Ports: []int{8080}, Replicas: 1,
		Resources: &model.ResourceSpec{CPUMilliCores: 25, MemoryMebibytes: 256},
	}
	reason, err := server.autoRightSizingAdmission(model.App{}, desired, &model.ResourceSpec{CPUMilliCores: 200})
	testkit.Requiref(t, !(err == nil || reason != "" || !strings.Contains(err.Error(), "actual CPU headroom")), "expected actual CPU headroom rejection, reason=%q err=%v", reason, err)
}

func TestAutoRightSizingAdmissionIgnoresCPURequestPressure(t *testing.T) {
	server := &Server{
		clusterNodeInventoryCache: newClusterInventory(time.Minute, nil),
		newClusterNodeClient: func() (*clusterNodeClient, error) {
			return nil, errors.New("cached inventory should be used")
		},
	}
	allocatableCPU, usedCPU, schedulableCPU, freeMemory := int64(1000), int64(100), int64(0), int64(512*1024*1024)
	server.clusterNodeInventoryCache.Set([]clusterNodeSnapshot{{
		node: model.ClusterNode{
			Status: "ready",
			CPU: &model.ClusterNodeCPUStats{
				AllocatableMilliCores:     &allocatableCPU,
				UsedMilliCores:            &usedCPU,
				SchedulableFreeMilliCores: &schedulableCPU,
			},
			Memory: &model.ClusterNodeMemoryStats{SchedulableFreeBytes: &freeMemory},
		},
	}})
	desired := model.AppSpec{
		Ports: []int{8080}, Replicas: 1,
		Resources: &model.ResourceSpec{CPUMilliCores: 25, MemoryMebibytes: 256},
	}
	reason, err := server.autoRightSizingAdmission(model.App{}, desired, &model.ResourceSpec{CPUMilliCores: 500})
	testkit.Requiref(t, !(err != nil || reason != ""), "expected request pressure to be ignored when actual CPU and memory are safe, reason=%q err=%v", reason, err)
}

func TestAutoRightSizingAdmissionBlocksInsufficientMemory(t *testing.T) {
	server := &Server{
		clusterNodeInventoryCache: newClusterInventory(time.Minute, nil),
		newClusterNodeClient: func() (*clusterNodeClient, error) {
			return nil, errors.New("cached inventory should be used")
		},
	}
	allocatableCPU, usedCPU, freeMemory := int64(1000), int64(100), int64(128*1024*1024)
	server.clusterNodeInventoryCache.Set([]clusterNodeSnapshot{{
		node: model.ClusterNode{
			Status: "ready",
			CPU: &model.ClusterNodeCPUStats{
				AllocatableMilliCores: &allocatableCPU,
				UsedMilliCores:        &usedCPU,
			},
			Memory: &model.ClusterNodeMemoryStats{SchedulableFreeBytes: &freeMemory},
		},
	}})
	desired := model.AppSpec{
		Ports: []int{8080}, Replicas: 1,
		Resources: &model.ResourceSpec{CPUMilliCores: 25, MemoryMebibytes: 256},
	}
	reason, err := server.autoRightSizingAdmission(model.App{}, desired, &model.ResourceSpec{CPUMilliCores: 200})
	testkit.Requiref(t, !(err == nil || reason != "" || !strings.Contains(err.Error(), "schedulable memory")), "expected memory rejection, reason=%q err=%v", reason, err)
}

func TestAutoRightSizingFailureBackoffMatchesTargetResources(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant, _ := stateStore.CreateTenant("right-sizing backoff")
	project, _ := stateStore.CreateProject(tenant.ID, "apps", "")
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "demo", Replicas: 1, Resources: &model.ResourceSpec{CPUMilliCores: 100}})
	mustNoErr(t, err)
	desired := app.Spec
	desired.Resources = &model.ResourceSpec{CPUMilliCores: 250, MemoryMebibytes: 256}
	op, _, err := stateStore.CreateAutoscalingDeployOperation(model.Operation{
		TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeSystem, RequestedByID: model.OperationRequestedByRightSizing,
		DesiredSpec: &desired,
	})
	mustNoErr(t, err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil || !found {
		t.Fatalf("claim operation: found=%t err=%v", found, err)
	}
	if _, err := stateStore.FailOperation(op.ID, "insufficient capacity"); err != nil {
		t.Fatalf("fail operation: %v", err)
	}
	server := &Server{store: stateStore}
	blocked, err := server.appHasRecentAutoRightSizingFailure(app, desired, time.Now().Add(-rightSizingAutoFailureBackoff))
	testkit.Requiref(t, !(err != nil || !blocked), "expected matching failure backoff, blocked=%t err=%v", blocked, err)
}

func TestAutoRightSizingQueuesMemoryOnlyDownscaleBelowCreationDefault(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name                                   string
		current, usage, wantRequest, wantLimit int64
	}{
		{"creation default", 512, 64, 384, 1024},
		{"five percent only", 320, 250, 304, 640},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			stateStore := newStoreTestDatabase(t, "")
			tenant := mustCreateTenant(t, stateStore, "Memory Resize Tenant")
			project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
			raiseManagedTestCap(t, stateStore, tenant.ID)
			app, err := stateStore.CreateApp(tenant.ID, project.ID, "worker", "", model.AppSpec{
				Image: "ghcr.io/example/worker:latest", Ports: []int{8080}, Replicas: 1,
				RuntimeID: "runtime_managed_shared",
				Resources: &model.ResourceSpec{CPUMilliCores: 20, MemoryMebibytes: test.current, MemoryLimitMebibytes: 2 * test.current},
			})
			mustNoErr(t, err)
			samples := rightSizingUsageSamples(tenant.ID, model.ClusterNodeWorkloadKindApp, app.ID, []rightSizingUsageValue{
				{cpuMilli: 20, memoryMiB: test.usage},
				{cpuMilli: 20, memoryMiB: test.usage},
				{cpuMilli: 20, memoryMiB: test.usage},
			})
			mustNoErr(t, stateStore.RecordResourceUsageSamples(samples, time.Time{}))
			server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
			mustNoErr(t, stateStore.SyncManagedAppObservedStatus(app.ID, "ready", 1, "serving", nil, nil, nil))
			app, _ = stateStore.GetApp(app.ID)
			_, op, alreadyCurrent, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
			testkit.Requiref(t, !(err != nil || alreadyCurrent || op == nil || op.DesiredSpec == nil || op.DesiredSpec.Resources == nil), "expected memory-only resize, op=%+v already_current=%t err=%v", op, alreadyCurrent, err)
			got := op.DesiredSpec.Resources
			testkit.Requiref(t, !(op.Type != model.OperationTypeAppMemoryResize || op.RequestedByID != rightSizingAutoDownscaleRequestedByID || got.CPUMilliCores != 20 || got.MemoryMebibytes != test.wantRequest || got.MemoryLimitMebibytes != test.wantLimit), "unexpected memory-only operation: op=%+v resources=%+v", op, got)
			_, duplicate, _, err := server.applyAutoAppRightSizingRecommendation(app, 24, 3)
			testkit.Requiref(t, !(err != nil || duplicate != nil), "memory resize must retain active-operation deduplication: op=%+v err=%v", duplicate, err)
		})
	}
}

type rightSizingUsageValue struct {
	cpuMilli  int64
	memoryMiB int64
}

func rightSizingUsageSamples(tenantID, targetKind, targetID string, values []rightSizingUsageValue) []model.ResourceUsageSample {
	now := time.Now().UTC().Add(-time.Duration(len(values)) * time.Minute)
	out := make([]model.ResourceUsageSample, 0, len(values))
	for index, value := range values {
		cpu := value.cpuMilli
		memory := value.memoryMiB * 1024 * 1024
		out = append(out, model.ResourceUsageSample{
			TenantID:      tenantID,
			TargetKind:    rightSizingSampleTargetKind(targetKind),
			TargetID:      targetID,
			ObservedAt:    now.Add(time.Duration(index) * time.Minute),
			CPUMilliCores: &cpu,
			MemoryBytes:   &memory,
		})
	}
	return out
}
