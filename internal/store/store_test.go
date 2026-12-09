package store

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
)

func recordTestMigrationCutover(t *testing.T, s *Store, op model.Operation, app model.App, targetRuntimeID string) {
	t.Helper()
	ready := true
	physical := app.Spec.Replicas
	if physical <= 0 {
		physical = 1
	}
	_, err := s.RecordAppMigrationLedger(model.AppMigrationLedger{
		TenantID:               op.TenantID,
		ProjectID:              app.ProjectID,
		AppID:                  app.ID,
		OperationID:            op.ID,
		OldRuntimeID:           op.SourceRuntimeID,
		NewRuntimeID:           targetRuntimeID,
		OldClusterID:           "cluster-old-test",
		NewClusterID:           "cluster-new-test",
		ImageRef:               app.Spec.Image,
		ImageReplicationStatus: model.AppMigrationEvidenceVerified,
		RuntimeObjectStatus:    model.AppMigrationEvidenceVerified,
		EndpointRequired:       model.AppHasClusterService(app.Spec),
		EndpointStatus: func() string {
			if model.AppHasClusterService(app.Spec) {
				return model.AppMigrationEvidenceReady
			}
			return model.AppMigrationEvidenceNotApplicable
		}(),
		EndpointReady:         &ready,
		PhysicalReplicas:      &physical,
		DesiredReplicas:       app.Spec.Replicas,
		Generation:            1,
		ObservedGeneration:    1,
		CutoverStatus:         model.AppMigrationCutoverVerified,
		OldArtifactsProtected: true,
		EvidenceSource:        model.OperationEvidenceSourceManualDebugBundle,
	})
	mustNoErr(t, err)
}

func TestFailAssignedAgentOperationAtomicallyFinalizesReleaseAttempt(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Agent Refusal")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example/demo:old",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	externalRuntime, _, err := s.CreateRuntime(tenant.ID, "external", model.RuntimeTypeExternalOwned, "", nil)
	mustNoErr(t, err)
	desired := app.Spec
	desired.RuntimeID = externalRuntime.ID
	op, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeMigrate,
		AppID:           app.ID,
		TargetRuntimeID: externalRuntime.ID,
		DesiredSpec:     &desired,
	})
	mustNoErr(t, err)
	claimed, found, err := s.ClaimNextPendingOperation()
	testkit.Requiref(t, !(err != nil || !found), "claim operation: found=%v err=%v", found, err)
	testkit.Requiref(t, claimed.Status == model.OperationStatusWaitingAgent, "expected waiting-agent operation, got %+v", claimed)
	attempt, err := s.CreateReleaseAttempt(model.ReleaseAttempt{
		TenantID:          tenant.ID,
		ProjectID:         project.ID,
		AppID:             app.ID,
		TriggerType:       model.ReleaseAttemptTriggerManualDeploy,
		TriggerActorType:  model.ReleaseAttemptActorUser,
		SourceOperationID: op.ID,
		RootOperationID:   op.ID,
		Status:            model.ReleaseAttemptStatusDeploying,
	})
	mustNoErr(t, err)

	failed, won, err := s.FailAssignedAgentOperation(op.ID, externalRuntime.ID, "zero-downtime migrate refused")
	testkit.Requiref(t, !(err != nil || !won), "fail assigned operation: won=%v err=%v", won, err)
	testkit.Requiref(t, !(failed.Status != model.OperationStatusFailed || failed.CompletedAt == nil), "expected failed terminal operation, got %+v", failed)
	updatedAttempt, err := s.GetReleaseAttempt(attempt.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(updatedAttempt.Status != model.ReleaseAttemptStatusFailed ||
		updatedAttempt.FailureOperationID != op.ID ||
		updatedAttempt.FailureEvidenceID == "" ||
		updatedAttempt.FinishedAt == nil), "expected release attempt failure closure, got %+v", updatedAttempt)
	evidence, err := s.ListOperationEvidence(model.OperationEvidenceFilter{
		TenantID:      tenant.ID,
		PlatformAdmin: true,
		OperationID:   op.ID,
		Limit:         10,
	})
	if err != nil || len(evidence) != 1 {
		t.Fatalf("expected one refusal evidence record, got %d err=%v", len(evidence), err)
	}
	if evidence[0].ID != updatedAttempt.FailureEvidenceID || evidence[0].Reason != "zero_downtime_preflight_refused" {
		t.Fatalf("unexpected refusal evidence: %+v", evidence[0])
	}
	steps, err := s.ListReleaseSteps(tenant.ID, false, attempt.ID)
	if err != nil || len(steps) != 1 {
		t.Fatalf("expected one release finalization step, got %d err=%v", len(steps), err)
	}
	if steps[0].Type != model.ReleaseStepTypeFinalize || steps[0].Status != model.ReleaseStepStatusFailed || steps[0].EvidenceID != evidence[0].ID {
		t.Fatalf("unexpected release finalization step: %+v", steps[0])
	}

	if _, won, err := s.FailAssignedAgentOperation(op.ID, externalRuntime.ID, "retry"); err != nil || won {
		t.Fatalf("terminal operation must reject a duplicate failure: won=%v err=%v", won, err)
	}
	steps, _ = s.ListReleaseSteps(tenant.ID, false, attempt.ID)
	evidence, _ = s.ListOperationEvidence(model.OperationEvidenceFilter{TenantID: tenant.ID, PlatformAdmin: true, OperationID: op.ID, Limit: 10})
	if len(steps) != 1 || len(evidence) != 1 {
		t.Fatalf("duplicate refusal must be idempotent, got steps=%d evidence=%d", len(steps), len(evidence))
	}
}

func TestFailAssignedAgentOperationHasSingleCASWinner(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant, _ := s.CreateTenant("Agent CAS")
	project, _ := s.CreateProject(tenant.ID, "web", "")
	app, _ := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "demo:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	externalRuntime, _, _ := s.CreateRuntime(tenant.ID, "external", model.RuntimeTypeExternalOwned, "", nil)
	desired := app.Spec
	desired.RuntimeID = externalRuntime.ID
	op, _ := s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeMigrate, AppID: app.ID, TargetRuntimeID: externalRuntime.ID, DesiredSpec: &desired})
	if _, found, err := s.ClaimNextPendingOperation(); err != nil || !found {
		t.Fatalf("claim operation: found=%v err=%v", found, err)
	}

	const contenders = 8
	results := make(chan bool, contenders)
	errors := make(chan error, contenders)
	var wg sync.WaitGroup
	for range contenders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, won, err := s.FailAssignedAgentOperation(op.ID, externalRuntime.ID, "refused")
			results <- won
			errors <- err
		}()
	}
	wg.Wait()
	close(results)
	close(errors)
	winners := 0
	for won := range results {
		if won {
			winners++
		}
	}
	for err := range errors {
		mustNoErr(t, err)
	}
	testkit.Requiref(t, winners == 1, "expected exactly one CAS winner, got %d", winners)
}

func TestManagedAndExternalOperationFlow(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Acme")
	project := mustCreateProject(t, s, tenant.ID, "web", "web project")
	app, err := s.CreateApp(tenant.ID, project.ID, "nginx", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:   500,
		MemoryMebibytes: 1024,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}

	deploySpec := app.Spec
	deploySpec.Replicas = 2
	deployOp, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &deploySpec,
	})
	mustNoErr(t, err)

	claimed, found, err := s.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected pending operation")
	testkit.Requiref(t, !(claimed.ID != deployOp.ID || claimed.Status != model.OperationStatusRunning), "unexpected claimed deploy operation: %+v", claimed)

	if _, err := s.CompleteManagedOperation(deployOp.ID, "/tmp/nginx.yaml", "done"); err != nil {
		t.Fatalf("complete managed operation: %v", err)
	}
	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(app.Status.CurrentReplicas != 2 || app.Spec.Replicas != 2), "expected replicas=2 after deploy, got status=%d spec=%d", app.Status.CurrentReplicas, app.Spec.Replicas)

	token, secret, err := s.CreateEnrollmentToken(tenant.ID, "worker", time.Hour)
	mustNoErr(t, err)
	testkit.Require(t, !(token.ID == "" || secret == ""), "expected enrollment token secret")
	externalRuntime, runtimeKey, err := s.ConsumeEnrollmentToken(secret, "tenant-vps-1", "https://vps.example.com", nil, "", "")
	mustNoErr(t, err)
	testkit.Require(t, runtimeKey != "", "expected runtime key")

	migrateOp, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeMigrate,
		AppID:           app.ID,
		TargetRuntimeID: externalRuntime.ID,
	})
	mustNoErr(t, err)
	claimed, found, err = s.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected migrate operation")
	testkit.Requiref(t, !(claimed.ID != migrateOp.ID || claimed.Status != model.OperationStatusWaitingAgent || claimed.AssignedRuntimeID != externalRuntime.ID), "unexpected claimed migrate operation: %+v", claimed)

	ops, err := s.ListAssignedOperations(externalRuntime.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(ops) != 1 || ops[0].ID != migrateOp.ID), "expected migrate operation assigned to runtime, got %+v", ops)
	recordTestMigrationCutover(t, s, migrateOp, app, externalRuntime.ID)

	if _, err := s.CompleteAgentOperation(migrateOp.ID, externalRuntime.ID, "/tmp/nginx-external.yaml", "migrated"); err != nil {
		t.Fatalf("complete agent operation: %v", err)
	}
	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(app.Status.CurrentRuntimeID != externalRuntime.ID || app.Spec.RuntimeID != externalRuntime.ID), "expected app runtime=%s, got status=%s spec=%s", externalRuntime.ID, app.Status.CurrentRuntimeID, app.Spec.RuntimeID)
}

func TestCreateAutoscalingDeployOperationRejectsActiveDeployAtomically(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Autoscaling Active Guard")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 2000, MemoryMebibytes: 4096}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Resources: &model.ResourceSpec{
			CPUMilliCores:   500,
			MemoryMebibytes: 512,
		},
	})
	mustNoErr(t, err)
	desired := app.Spec
	desired.Resources = &model.ResourceSpec{CPUMilliCores: 750, MemoryMebibytes: 768}
	first, outcome, err := s.CreateAutoscalingDeployOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeSystem,
		RequestedByID:   model.OperationRequestedByRightSizing,
		AppID:           app.ID,
		DesiredSpec:     &desired,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(outcome.Decision != AutoscalingDeployDecisionQueued || first.ID == ""), "expected queued first operation, op=%+v outcome=%+v", first, outcome)
	second, outcome, err := s.CreateAutoscalingDeployOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeSystem,
		RequestedByID:   model.OperationRequestedByRightSizing,
		AppID:           app.ID,
		DesiredSpec:     &desired,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(outcome.Decision != AutoscalingDeployDecisionActiveDeployExists || outcome.ExistingOperationID != first.ID), "expected active deploy skip for %s, op=%+v outcome=%+v", first.ID, second, outcome)
	testkit.Requiref(t, second.ID == "", "expected no second operation to be created, got %+v", second)
	ops, err := s.ListOperationsByApp(tenant.ID, false, app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 1, "expected exactly one operation, got %+v", ops)
}

func TestCreateAutoscalingDeployOperationRejectsAlreadyCurrentState(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Autoscaling Noop Guard")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 2000, MemoryMebibytes: 4096}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Resources: &model.ResourceSpec{
			CPUMilliCores:   500,
			MemoryMebibytes: 512,
		},
	})
	mustNoErr(t, err)
	desired := app.Spec
	desired.Resources = &model.ResourceSpec{CPUMilliCores: 750, MemoryMebibytes: 768}
	first, outcome, err := s.CreateAutoscalingDeployOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeSystem,
		RequestedByID:   model.OperationRequestedByRightSizing,
		AppID:           app.ID,
		DesiredSpec:     &desired,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, outcome.Decision == AutoscalingDeployDecisionQueued, "expected queued first operation, outcome=%+v", outcome)
	if _, err := s.CompleteManagedOperation(first.ID, "/tmp/demo.yaml", "autoscaling applied"); err != nil {
		t.Fatalf("complete first autoscaling deploy: %v", err)
	}
	noop, outcome, err := s.CreateAutoscalingDeployOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeSystem,
		RequestedByID:   model.OperationRequestedByRightSizing,
		AppID:           app.ID,
		DesiredSpec:     &desired,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, outcome.Decision == AutoscalingDeployDecisionAlreadyCurrent, "expected already-current skip, op=%+v outcome=%+v", noop, outcome)
	testkit.Requiref(t, noop.ID == "", "expected no noop operation to be created, got %+v", noop)
	ops, err := s.ListOperationsByApp(tenant.ID, false, app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 1, "expected only the completed operation, got %+v", ops)
}

func TestCreateImageRebuildOperationReusesActiveOperation(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "image rebuild reuse")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	app, err := s.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image: "registry.example/demo:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID,
	}, model.AppSource{Type: model.AppSourceTypeUpload, UploadID: "upload_1", BuildStrategy: model.AppBuildStrategyDockerfile})
	mustNoErr(t, err)
	operation := model.Operation{
		TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeImport,
		RequestedByType: model.ActorTypeSystem, RequestedByID: model.OperationRequestedByImageRebuild,
		DesiredSpec: &app.Spec, DesiredSource: model.AppBuildSource(app),
	}
	first, result, err := s.CreateImageRebuildOperation(operation)
	testkit.Requiref(t, !(err != nil || !result.Created), "create first image rebuild: op=%+v result=%+v err=%v", first, result, err)
	second, result, err := s.CreateImageRebuildOperation(operation)
	testkit.Requiref(t, !(err != nil || result.Created), "reuse active image rebuild: op=%+v result=%+v err=%v", second, result, err)
	testkit.Requiref(t, second.ID == first.ID, "expected active image rebuild %q to be reused, got %q", first.ID, second.ID)
}

func TestDeployCompletionPreservesIndependentlyUpdatedRightSizingPolicy(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Right-Sizing Policy Isolation")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 2000, MemoryMebibytes: 4096}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		RightSizing: &model.AppRightSizingSpec{
			Mode:        model.AppRightSizingModeAuto,
			WindowHours: 168,
			MinSamples:  12,
		},
	})
	mustNoErr(t, err)

	staleDesired := app.Spec
	staleDesired.Replicas = 2
	deploy, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &staleDesired,
	})
	mustNoErr(t, err)
	updated, err := s.UpdateAppRightSizing(app.ID, model.AppRightSizingSpec{
		Mode:        model.AppRightSizingModeRecommend,
		WindowHours: 24,
		MinSamples:  6,
	})
	mustNoErr(t, err)
	if got := updated.Spec.RightSizing; got == nil || got.Mode != model.AppRightSizingModeRecommend {
		t.Fatalf("unexpected independently updated policy: %+v", got)
	}

	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected pending deploy operation")
	}
	completed, err := s.CompleteManagedOperation(deploy.ID, "/tmp/demo.yaml", "deployed")
	mustNoErr(t, err)
	if completed.DesiredSpec == nil || completed.DesiredSpec.RightSizing == nil || completed.DesiredSpec.RightSizing.Mode != model.AppRightSizingModeRecommend {
		t.Fatalf("completed deploy snapshot rolled back right-sizing policy: %+v", completed.DesiredSpec)
	}
	stored, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, stored.Spec.Replicas == 2, "expected workload deploy to apply replicas=2, got %d", stored.Spec.Replicas)
	if got := stored.Spec.RightSizing; got == nil || got.Mode != model.AppRightSizingModeRecommend || got.WindowHours != 24 || got.MinSamples != 6 {
		t.Fatalf("deploy completion rolled back independent right-sizing policy: %+v", got)
	}
}

func TestNodeUpdaterTaskLifecycle(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Node Updater Tenant")
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)

	updater, token, err := s.EnrollNodeUpdater(
		nodeSecret,
		"worker-1",
		"https://worker-1.example.com",
		map[string]string{"zone": "test-a"},
		"worker-1",
		"machine-1",
		"v1",
		"join-v1",
		[]string{"tasks", "heartbeat", "tasks"},
	)
	mustNoErr(t, err)
	testkit.Requiref(t, !(updater.ID == "" || token == ""), "expected updater id and token, got updater=%+v token=%q", updater, token)
	testkit.Requiref(t, updater.TokenHash == "", "expected redacted updater token hash, got %q", updater.TokenHash)
	testkit.Requiref(t, !(updater.RuntimeID == "" || updater.MachineID == ""), "expected runtime and machine linkage, got %+v", updater)

	authenticated, principal, err := s.AuthenticateNodeUpdater(token)
	mustNoErr(t, err)
	testkit.Requiref(t, !(authenticated.ID != updater.ID || principal.ActorType != model.ActorTypeNodeUpdater || principal.ActorID != updater.ID), "unexpected authenticated updater=%+v principal=%+v", authenticated, principal)

	heartbeat, err := s.UpdateNodeUpdaterHeartbeat(updater.ID, model.NodeUpdater{
		Capabilities:      []string{"diagnose-node", "heartbeat", "restart-k3s-agent"},
		UpdaterVersion:    "v2",
		JoinScriptVersion: "join-v2",
		K3SVersion:        "k3s version v1.32.0+k3s1",
		OS:                "linux",
		Arch:              "amd64",
		LastError:         "previous task failed",
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(heartbeat.UpdaterVersion != "v2" || heartbeat.K3SVersion == "" || heartbeat.LastHeartbeatAt == nil), "unexpected heartbeat updater: %+v", heartbeat)

	requester := model.Principal{
		ActorType: model.ActorTypeAPIKey,
		ActorID:   "apikey_test",
		TenantID:  tenant.ID,
	}
	firstTask, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypeDiagnoseNode, map[string]string{"reason": "first"})
	mustNoErr(t, err)
	secondTask, err := s.CreateNodeUpdateTask(requester, "", updater.ClusterNodeName, "", model.NodeUpdateTaskTypeRestartK3SAgent, nil)
	mustNoErr(t, err)

	pending, err := s.ListPendingNodeUpdateTasks(updater.ID, 1)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(pending) != 1 || pending[0].ID != firstTask.ID), "expected first pending task, got %+v", pending)

	claimed, err := s.ClaimNodeUpdateTask(firstTask.ID, updater.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(claimed.Status != model.NodeUpdateTaskStatusRunning || claimed.ClaimedAt == nil), "expected running claimed task, got %+v", claimed)

	logged, err := s.AppendNodeUpdateTaskLog(firstTask.ID, updater.ID, "diagnosis complete")
	mustNoErr(t, err)
	if len(logged.Logs) != 1 || logged.Logs[0].Message != "diagnosis complete" {
		t.Fatalf("expected task log, got %+v", logged.Logs)
	}

	completed, err := s.CompleteNodeUpdateTask(firstTask.ID, updater.ID, model.NodeUpdateTaskStatusCompleted, "ok", "")
	mustNoErr(t, err)
	testkit.Requiref(t, !(completed.Status != model.NodeUpdateTaskStatusCompleted || completed.CompletedAt == nil), "expected completed task, got %+v", completed)

	pending, err = s.ListPendingNodeUpdateTasks(updater.ID, 10)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(pending) != 1 || pending[0].ID != secondTask.ID), "expected second task to remain pending, got %+v", pending)

	otherTenant := mustCreateTenant(t, s, "Other Tenant")
	_, err = s.CreateNodeUpdateTask(model.Principal{
		ActorType: model.ActorTypeAPIKey,
		ActorID:   "apikey_other",
		TenantID:  otherTenant.ID,
	}, updater.ID, "", "", model.NodeUpdateTaskTypeDiagnoseNode, nil)
	testkit.Requiref(t, errors.Is(err, ErrNotFound), "expected cross-tenant task creation to be hidden, got %v", err)
}

func TestListPendingNodeUpdateTasksPrioritizesUpdaterUpgradeInventoryAndStorageMaintenance(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Node Updater Priority Tenant")
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	updater, _, err := s.EnrollNodeUpdater(
		nodeSecret,
		"worker-1",
		"https://worker-1.example.com",
		nil,
		"worker-1",
		"machine-1",
		"v2",
		"join-v2",
		[]string{
			"heartbeat",
			"tasks",
			model.NodeUpdateTaskTypePrepullAppImages,
			model.NodeUpdateTaskTypeReplicateAppImage,
			model.NodeUpdateTaskTypeReportImageCache,
			model.NodeUpdateTaskTypePruneImageCache,
			model.NodeUpdateTaskTypeDecommissionLocalPV,
			model.NodeUpdateTaskTypeUpgradeUpdater,
		},
	)
	mustNoErr(t, err)
	requester := model.Principal{
		ActorType: model.ActorTypeAPIKey,
		ActorID:   "apikey_test",
		TenantID:  tenant.ID,
	}
	prepull, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypePrepullAppImages, map[string]string{
		"app_id": "app_1",
		"images": "registry.example/app:stale",
	})
	mustNoErr(t, err)
	replicate, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypeReplicateAppImage, map[string]string{
		"priority": model.ImageReplicationPriorityDeployBlocking,
		"image_id": "image_1",
	})
	mustNoErr(t, err)
	report, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypeReportImageCache, map[string]string{
		"reason": "test-inventory",
	})
	mustNoErr(t, err)
	prune, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypePruneImageCache, map[string]string{
		"dry_run": "true",
	})
	mustNoErr(t, err)
	decommission, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypeDecommissionLocalPV, map[string]string{
		"dry_run": "true",
	})
	mustNoErr(t, err)
	upgrade, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypeUpgradeUpdater, nil)
	mustNoErr(t, err)

	pending, err := s.ListPendingNodeUpdateTasks(updater.ID, 1)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(pending) != 1 || pending[0].ID != upgrade.ID), "expected updater upgrade to be delivered first, got %+v", pending)

	pending, err = s.ListPendingNodeUpdateTasks(updater.ID, 10)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(pending) != 6 ||
		pending[0].ID != upgrade.ID ||
		pending[1].ID != replicate.ID ||
		pending[2].ID != report.ID ||
		pending[3].ID != prune.ID ||
		pending[4].ID != decommission.ID ||
		pending[5].ID != prepull.ID), "expected upgrade, deploy-blocking replication, inventory, storage maintenance, then prepull, got %+v", pending)
}

func TestAppDatabaseImportJobAndAccessGrantLifecycle(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Import Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	})
	mustNoErr(t, err)
	upload, err := s.CreateSourceUpload(tenant.ID, "dump.sql", "application/sql", []byte("select 1;"))
	mustNoErr(t, err)
	job, err := s.CreateAppDatabaseImportJob(model.AppDatabaseImportJob{
		AppID:                app.ID,
		TenantID:             tenant.ID,
		SourceUploadID:       upload.ID,
		SourceUploadFilename: upload.Filename,
		SourceUploadSHA256:   upload.SHA256,
		Format:               model.AppDatabaseImportFormatSQL,
		Status:               model.OperationStatusPending,
	})
	mustNoErr(t, err)
	pending, err := s.ListPendingAppDatabaseImportJobs(10)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(pending) != 1 || pending[0].ID != job.ID), "expected pending import job, got %+v", pending)
	claimed, err := s.ClaimAppDatabaseImportJob(job.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(claimed.Status != model.OperationStatusRunning || claimed.StartedAt == nil), "unexpected claimed job: %+v", claimed)
	logged, err := s.AppendAppDatabaseImportJobLog(job.ID, "loaded dump")
	mustNoErr(t, err)
	if len(logged.Logs) != 1 || logged.Logs[0].Message != "loaded dump" {
		t.Fatalf("unexpected job logs: %+v", logged.Logs)
	}
	completed, err := s.CompleteAppDatabaseImportJob(job.ID, model.OperationStatusCompleted, "done", "")
	mustNoErr(t, err)
	testkit.Requiref(t, !(completed.Status != model.OperationStatusCompleted || completed.CompletedAt == nil || completed.ResultMessage != "done"), "unexpected completed job: %+v", completed)

	expiresAt := time.Now().UTC().Add(time.Hour)
	grant, secret, err := s.CreateAppDatabaseAccessGrant(model.AppDatabaseAccessGrant{
		AppID:     app.ID,
		TenantID:  tenant.ID,
		Label:     "legacy-vps",
		Mode:      model.AppDatabaseAccessModeReadWrite,
		ExpiresAt: &expiresAt,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(secret == "" || grant.TokenHash != "" || grant.TokenPrefix == ""), "expected one-time secret and redacted grant, got grant=%+v secret=%q", grant, secret)
	authenticated, err := s.AuthenticateAppDatabaseAccessGrant(app.ID, grant.ID, secret)
	mustNoErr(t, err)
	testkit.Requiref(t, !(authenticated.ID != grant.ID || authenticated.LastUsedAt == nil), "unexpected authenticated grant: %+v", authenticated)
	removed, err := s.RevokeAppDatabaseAccessGrant(app.ID, grant.ID)
	mustNoErr(t, err)
	testkit.Require(t, removed, "expected access grant to be revoked")
	if _, err := s.AuthenticateAppDatabaseAccessGrant(app.ID, grant.ID, secret); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected revoked grant conflict, got %v", err)
	}
}

func TestCreateNodeUpdateTaskRejectsUnsupportedUpdaterCapabilities(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Node Updater Capability Tenant")
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	updater, _, err := s.EnrollNodeUpdater(
		nodeSecret,
		"worker-1",
		"https://worker-1.example.com",
		nil,
		"worker-1",
		"machine-1",
		"v1",
		"join-v1",
		nil,
	)
	mustNoErr(t, err)
	requester := model.Principal{
		ActorType: model.ActorTypeAPIKey,
		ActorID:   "apikey_test",
		TenantID:  tenant.ID,
	}
	if _, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypePrepullAppImages, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected prepull-app-images to be rejected for legacy updater, got %v", err)
	}
	supported, err := s.NodeUpdaterTargetSupportsTask(updater.ID, "", "", model.NodeUpdateTaskTypePrepullAppImages)
	mustNoErr(t, err)
	testkit.Require(t, !supported, "expected legacy updater to not support prepull-app-images")
	if _, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypeUpgradeUpdater, nil); err != nil {
		t.Fatalf("expected upgrade-node-updater to remain allowed for legacy updater: %v", err)
	}
	updater, err = s.UpdateNodeUpdaterHeartbeat(updater.ID, model.NodeUpdater{
		Capabilities:   []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePrepullAppImages},
		UpdaterVersion: "v2",
	})
	mustNoErr(t, err)
	if _, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypePrepullAppImages, map[string]string{"images": "registry.example/app@sha256:abc"}); err != nil {
		t.Fatalf("expected prepull-app-images to be allowed after capability heartbeat: %v", err)
	}
	supported, err = s.NodeUpdaterTargetSupportsTask("", updater.ClusterNodeName, "", model.NodeUpdateTaskTypePrepullAppImages)
	mustNoErr(t, err)
	testkit.Require(t, supported, "expected capable updater to support prepull-app-images")
}

func TestCreateNodeUpdateTaskDeduplicatesPendingPrepullAppImages(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Node Updater Dedup Tenant")
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	updater, _, err := s.EnrollNodeUpdater(
		nodeSecret,
		"worker-1",
		"https://worker-1.example.com",
		nil,
		"worker-1",
		"machine-1",
		"v2",
		"join-v2",
		[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypePrepullAppImages},
	)
	mustNoErr(t, err)
	requester := model.Principal{
		ActorType: model.ActorTypeAPIKey,
		ActorID:   "apikey_test",
		TenantID:  tenant.ID,
	}
	payload := map[string]string{"images": "registry.example/app:git-abc", "app_id": "app_1"}
	first, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypePrepullAppImages, payload)
	mustNoErr(t, err)
	second, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypePrepullAppImages, map[string]string{"app_id": "app_1", "images": "registry.example/app:git-abc"})
	mustNoErr(t, err)
	testkit.Requiref(t, second.ID == first.ID, "expected duplicate prepull task to reuse %s, got %s", first.ID, second.ID)
	tasks, err := s.ListNodeUpdateTasks(tenant.ID, false, updater.ID, "")
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 1, "expected one deduplicated task, got %+v", tasks)

	claimed, err := s.ClaimNodeUpdateTask(first.ID, updater.ID)
	mustNoErr(t, err)
	third, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypePrepullAppImages, payload)
	mustNoErr(t, err)
	testkit.Requiref(t, third.ID == claimed.ID, "expected running duplicate prepull task to reuse %s, got %s", claimed.ID, third.ID)
	if _, err := s.CompleteNodeUpdateTask(claimed.ID, updater.ID, model.NodeUpdateTaskStatusCompleted, "ok", ""); err != nil {
		t.Fatalf("complete task: %v", err)
	}
	fourth, err := s.CreateNodeUpdateTask(requester, updater.ID, "", "", model.NodeUpdateTaskTypePrepullAppImages, payload)
	mustNoErr(t, err)
	testkit.Requiref(t, fourth.ID != first.ID, "expected new task after completion, got reused %s", fourth.ID)
}

func TestProjectDefaultRuntimeAppliesToNewAppsAndServices(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Default Runtime Tenant")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:    2_000,
		MemoryMebibytes:  4_096,
		StorageGibibytes: 20,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}
	defaultRuntime, _, err := s.CreateRuntime(tenant.ID, "primary-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	otherRuntime, _, err := s.CreateRuntime(tenant.ID, "secondary-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	project := mustCreateProject(t, s, tenant.ID, "apps", "", defaultRuntime.ID)
	testkit.Requiref(t, project.DefaultRuntimeID == defaultRuntime.ID, "expected project default runtime %q, got %q", defaultRuntime.ID, project.DefaultRuntimeID)

	defaultedApp, err := s.CreateApp(tenant.ID, project.ID, "defaulted", "", model.AppSpec{
		Image:    "nginx:1.27",
		Ports:    []int{80},
		Replicas: 1,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, defaultedApp.Spec.RuntimeID == defaultRuntime.ID, "expected app runtime %q, got %q", defaultRuntime.ID, defaultedApp.Spec.RuntimeID)
	if defaultedApp.Spec.RightSizing == nil || defaultedApp.Spec.RightSizing.Mode != model.AppRightSizingModeAuto {
		t.Fatalf("expected new app to default to automatic right-sizing, got %+v", defaultedApp.Spec.RightSizing)
	}

	movedApp, err := s.CreateApp(tenant.ID, project.ID, "moved", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: otherRuntime.ID,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, movedApp.Spec.RuntimeID == otherRuntime.ID, "expected explicit runtime %q, got %q", otherRuntime.ID, movedApp.Spec.RuntimeID)

	service, err := s.CreateBackingService(tenant.ID, project.ID, "db", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{
			Database: "app",
			User:     "app",
		},
	})
	mustNoErr(t, err)
	if service.Spec.Postgres == nil || service.Spec.Postgres.RuntimeID != defaultRuntime.ID {
		t.Fatalf("expected service runtime %q, got %+v", defaultRuntime.ID, service.Spec.Postgres)
	}
	if got := service.Spec.Postgres.Resources; got == nil ||
		got.MemoryMebibytes != model.DefaultManagedPostgresMemoryMebibytes ||
		got.MemoryLimitMebibytes != model.DefaultPostgresMemoryLimitMebibytes(model.DefaultManagedPostgresMemoryMebibytes) {
		t.Fatalf("expected postgres memory request and headroom defaults, got %+v", got)
	}
}

func TestProjectRuntimeReservationRestrictsOtherProjects(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Dedicated Runtime Tenant")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:    4_000,
		MemoryMebibytes:  8_192,
		StorageGibibytes: 40,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}
	projectA := mustCreateProject(t, s, tenant.ID, "alpha", "")
	projectB := mustCreateProject(t, s, tenant.ID, "beta", "")
	dedicatedRuntime, _, err := s.CreateRuntime(tenant.ID, "alpha-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	sharedRuntime, _, err := s.CreateRuntime(tenant.ID, "beta-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)

	reservation, err := s.ReserveProjectRuntime(projectA.ID, dedicatedRuntime.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(reservation.ProjectID != projectA.ID || reservation.RuntimeID != dedicatedRuntime.ID), "unexpected reservation: %+v", reservation)
	if _, err := s.ReserveProjectRuntime(projectA.ID, dedicatedRuntime.ID); err != nil {
		t.Fatalf("repeat reservation should be idempotent: %v", err)
	}

	if _, err := s.CreateApp(tenant.ID, projectA.ID, "alpha-app", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: dedicatedRuntime.ID,
	}); err != nil {
		t.Fatalf("create app on reserved runtime for owning project: %v", err)
	}
	alphaMovable, err := s.CreateApp(tenant.ID, projectA.ID, "alpha-movable", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: sharedRuntime.ID,
	})
	mustNoErr(t, err)
	if _, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeMigrate,
		AppID:           alphaMovable.ID,
		TargetRuntimeID: dedicatedRuntime.ID,
	}); err != nil {
		t.Fatalf("same-project migrate to dedicated runtime should be allowed: %v", err)
	}
	betaApp, err := s.CreateApp(tenant.ID, projectB.ID, "beta-app", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: sharedRuntime.ID,
	})
	mustNoErr(t, err)
	if _, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeMigrate,
		AppID:           betaApp.ID,
		TargetRuntimeID: dedicatedRuntime.ID,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected beta migrate to dedicated runtime to conflict, got %v", err)
	}
	if _, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeFailover,
		AppID:           betaApp.ID,
		TargetRuntimeID: dedicatedRuntime.ID,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected beta failover to dedicated runtime to conflict, got %v", err)
	}
	if _, err := s.CreateApp(tenant.ID, projectB.ID, "beta-on-alpha", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: dedicatedRuntime.ID,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected beta app on dedicated runtime to conflict, got %v", err)
	}
	if _, err := s.UpdateProjectFields(projectB.ID, ProjectUpdate{DefaultRuntimeID: &dedicatedRuntime.ID}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected beta default runtime update to conflict, got %v", err)
	}
	if _, err := s.CreateBackingService(tenant.ID, projectB.ID, "beta-db", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{
			Database:  "app",
			User:      "app",
			RuntimeID: dedicatedRuntime.ID,
		},
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected beta backing service on dedicated runtime to conflict, got %v", err)
	}
}

func TestProjectRuntimeReservationRejectsSharedRuntimeAndExistingBlockers(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Dedicated Runtime Blocker Tenant")
	projectA := mustCreateProject(t, s, tenant.ID, "alpha", "")
	projectB := mustCreateProject(t, s, tenant.ID, "beta", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "used-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)

	if _, err := s.ReserveProjectRuntime(projectA.ID, model.DefaultManagedRuntimeID); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected managed shared reservation to be invalid, got %v", err)
	}
	if _, err := s.UpdateProjectFields(projectB.ID, ProjectUpdate{DefaultRuntimeID: &runtimeObj.ID}); err != nil {
		t.Fatalf("set beta default runtime: %v", err)
	}
	if _, err := s.ReserveProjectRuntime(projectA.ID, runtimeObj.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected runtime with another project default to conflict, got %v", err)
	}
}

func TestMigrateOperationAppliesDesiredSpecAndSource(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Acme")
	project := mustCreateProject(t, s, tenant.ID, "web", "web project")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:   500,
		MemoryMebibytes: 1024,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}

	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:       model.AppSourceTypeGitHubPublic,
		RepoURL:    "https://github.com/example/demo",
		RepoBranch: "main",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)
	externalRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-vps-1", model.RuntimeTypeExternalOwned, "https://vps.example.com", nil)
	mustNoErr(t, err)

	desiredSpec := app.Spec
	desiredSpec.Image = "registry.pull.example/fugue-apps/demo:git-new"
	desiredSpec.Ports = []int{8080}
	desiredSpec.RuntimeID = externalRuntime.ID
	desiredSource := model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		RepoBranch:       "main",
		CommitSHA:        "newcommit",
		ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-new",
		ComposeDependsOn: []string{"redis"},
	}

	migrateOp, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeMigrate,
		AppID:           app.ID,
		TargetRuntimeID: externalRuntime.ID,
		DesiredSpec:     &desiredSpec,
		DesiredSource:   &desiredSource,
	})
	mustNoErr(t, err)

	claimed, found, err := s.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected migrate operation")
	testkit.Requiref(t, !(claimed.ID != migrateOp.ID || claimed.Status != model.OperationStatusWaitingAgent || claimed.AssignedRuntimeID != externalRuntime.ID), "unexpected claimed migrate operation: %+v", claimed)
	recordTestMigrationCutover(t, s, migrateOp, app, externalRuntime.ID)

	if _, err := s.CompleteAgentOperation(migrateOp.ID, externalRuntime.ID, "/tmp/nginx-external.yaml", "migrated"); err != nil {
		t.Fatalf("complete agent migrate operation: %v", err)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	if got := app.Spec.RuntimeID; got != externalRuntime.ID {
		t.Fatalf("expected runtime %q, got %q", externalRuntime.ID, got)
	}
	if got := app.Spec.Image; got != desiredSpec.Image {
		t.Fatalf("expected image %q, got %q", desiredSpec.Image, got)
	}
	if got := app.Route.ServicePort; got != 8080 {
		t.Fatalf("expected route service port 8080, got %d", got)
	}
	testkit.Require(t, app.Source != nil, "expected source to be updated")
	if got := app.Source.CommitSHA; got != desiredSource.CommitSHA {
		t.Fatalf("expected commit %q, got %q", desiredSource.CommitSHA, got)
	}
	if got := app.Source.ResolvedImageRef; got != desiredSource.ResolvedImageRef {
		t.Fatalf("expected resolved image ref %q, got %q", desiredSource.ResolvedImageRef, got)
	}
	testkit.Requiref(t, app.Status.Phase == "migrated", "expected phase migrated, got %q", app.Status.Phase)
}

func TestSyncManagedOwnedClusterRuntimeStatuses(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Acme")

	_, secretReady, err := s.CreateNodeKey(tenant.ID, "ready")
	mustNoErr(t, err)
	_, runtimeReady, err := s.BootstrapClusterNode(secretReady, "cluster-ready", "https://ready.example.com", nil, "cluster-ready", "cluster-ready")
	mustNoErr(t, err)
	_, secretNotReady, err := s.CreateNodeKey(tenant.ID, "not-ready")
	mustNoErr(t, err)
	_, runtimeNotReady, err := s.BootstrapClusterNode(secretNotReady, "cluster-not-ready", "https://not-ready.example.com", nil, "cluster-not-ready", "cluster-not-ready")
	mustNoErr(t, err)
	readyNodeName := runtimeReady.ClusterNodeName
	if readyNodeName == "" {
		readyNodeName = runtimeReady.Name
	}
	notReadyNodeName := runtimeNotReady.ClusterNodeName
	if notReadyNodeName == "" {
		notReadyNodeName = runtimeNotReady.Name
	}
	beforeSeenAt := runtimeReady.LastSeenAt
	beforeHeartbeatAt := runtimeReady.LastHeartbeatAt
	testkit.Require(t, !(beforeSeenAt == nil || beforeHeartbeatAt == nil), "expected bootstrap runtime timestamps to be set")

	time.Sleep(10 * time.Millisecond)

	changed, err := s.SyncManagedOwnedClusterRuntimeStatuses(map[string]bool{
		readyNodeName:    true,
		notReadyNodeName: false,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, changed == 2, "expected 2 runtime status changes, got %d", changed)

	runtimeReady, err = s.GetRuntime(runtimeReady.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, runtimeReady.Status == model.RuntimeStatusActive, "expected ready runtime active, got %q", runtimeReady.Status)
	if runtimeReady.LastSeenAt == nil || !runtimeReady.LastSeenAt.After(*beforeSeenAt) {
		t.Fatalf("expected ready runtime last_seen_at to advance, got %v <= %v", runtimeReady.LastSeenAt, beforeSeenAt)
	}
	if runtimeReady.LastHeartbeatAt == nil || !runtimeReady.LastHeartbeatAt.After(*beforeHeartbeatAt) {
		t.Fatalf("expected ready runtime last_heartbeat_at to advance, got %v <= %v", runtimeReady.LastHeartbeatAt, beforeHeartbeatAt)
	}
	runtimeNotReady, err = s.GetRuntime(runtimeNotReady.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, runtimeNotReady.Status == model.RuntimeStatusOffline, "expected not-ready runtime offline, got %q", runtimeNotReady.Status)
	notReadyMachine, err := s.GetMachineByClusterNodeName(notReadyNodeName)
	mustNoErr(t, err)
	testkit.Requiref(t, notReadyMachine.Status == model.RuntimeStatusOffline, "expected not-ready machine offline, got %q", notReadyMachine.Status)

	changed, err = s.SyncManagedOwnedClusterRuntimeStatuses(map[string]bool{
		readyNodeName:    false,
		notReadyNodeName: true,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, changed == 2, "expected 2 runtime status changes, got %d", changed)
	readyMachine, err := s.GetMachineByClusterNodeName(readyNodeName)
	mustNoErr(t, err)
	testkit.Requiref(t, readyMachine.Status == model.RuntimeStatusOffline, "expected ready machine offline after resync, got %q", readyMachine.Status)
	notReadyMachine, err = s.GetMachineByClusterNodeName(notReadyNodeName)
	mustNoErr(t, err)
	testkit.Requiref(t, notReadyMachine.Status == model.RuntimeStatusActive, "expected not-ready machine active after resync, got %q", notReadyMachine.Status)
}

func TestStatefulFailoverOperationUsesAppFailoverPolicy(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Failover Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "target-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: sourceRuntime.ID,
		Workspace: &model.AppWorkspaceSpec{},
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
		},
		Failover: &model.AppFailoverSpec{
			TargetRuntimeID: targetRuntime.ID,
			Auto:            true,
		},
	})
	mustNoErr(t, err)

	op, err := s.CreateOperation(model.Operation{
		TenantID: tenant.ID,
		Type:     model.OperationTypeFailover,
		AppID:    app.ID,
	})
	mustNoErr(t, err)
	if got := op.SourceRuntimeID; got != sourceRuntime.ID {
		t.Fatalf("expected source runtime %q, got %q", sourceRuntime.ID, got)
	}
	if got := op.TargetRuntimeID; got != targetRuntime.ID {
		t.Fatalf("expected target runtime %q, got %q", targetRuntime.ID, got)
	}

	if _, err := s.CreateOperation(model.Operation{
		TenantID: tenant.ID,
		Type:     model.OperationTypeFailover,
		AppID:    app.ID,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected failover conflict while another operation is in flight, got %v", err)
	}
}

func TestDatabaseSwitchoverOperationUsesManagedPostgresPrimaryAndPreservesAppStatus(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Database Switchover")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	appRuntime, _, err := s.CreateRuntime(tenant.ID, "app-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	databaseSource, _, err := s.CreateRuntime(tenant.ID, "db-source", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	databaseTarget, _, err := s.CreateRuntime(tenant.ID, "db-target", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: appRuntime.ID,
		Postgres: &model.AppPostgresSpec{
			Database:  "demo",
			RuntimeID: databaseSource.ID,
		},
	})
	mustNoErr(t, err)
	currentApp, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	currentDatabase := OwnedManagedPostgresSpec(currentApp)
	testkit.Requiref(t, currentDatabase != nil, "expected owned managed postgres spec, got app=%+v", currentApp)
	if got := currentDatabase.RuntimeID; got != databaseSource.ID {
		t.Fatalf("expected owned managed postgres runtime %q, got %q", databaseSource.ID, got)
	}

	deploySpec := app.Spec
	deployOp, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &deploySpec,
	})
	mustNoErr(t, err)
	if _, err := s.CompleteManagedOperation(deployOp.ID, "/tmp/demo.yaml", "deployed"); err != nil {
		t.Fatalf("complete deploy operation: %v", err)
	}

	switchoverOp, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeDatabaseSwitchover,
		AppID:           app.ID,
		TargetRuntimeID: databaseTarget.ID,
	})
	mustNoErr(t, err)
	if got := switchoverOp.SourceRuntimeID; got != databaseSource.ID {
		t.Fatalf("expected database source runtime %q, got %q", databaseSource.ID, got)
	}
	if got := switchoverOp.TargetRuntimeID; got != databaseTarget.ID {
		t.Fatalf("expected database target runtime %q, got %q", databaseTarget.ID, got)
	}

	finalSpec := deploySpec
	finalSpec.Postgres = &model.AppPostgresSpec{
		Database:                "demo",
		RuntimeID:               databaseTarget.ID,
		FailoverTargetRuntimeID: databaseSource.ID,
		Instances:               2,
		SynchronousReplicas:     1,
	}
	if _, err := s.CompleteManagedOperationWithResult(
		switchoverOp.ID,
		"/tmp/demo-db.yaml",
		"managed postgres switched over",
		&finalSpec,
		nil,
	); err != nil {
		t.Fatalf("complete database switchover operation: %v", err)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Status.Phase == "deployed", "expected app phase to remain deployed, got %q", app.Status.Phase)
	testkit.Requiref(t, app.Status.LastOperationID == deployOp.ID, "expected last operation to stay %q, got %q", deployOp.ID, app.Status.LastOperationID)
	testkit.Requiref(t, app.Status.LastMessage == "deployed", "expected last message to stay deployed, got %q", app.Status.LastMessage)
	if app.Spec.Postgres != nil {
		t.Fatalf("expected app spec postgres to remain externalized, got %+v", app.Spec.Postgres)
	}
	currentDatabase = OwnedManagedPostgresSpec(app)
	testkit.Require(t, currentDatabase != nil, "expected owned managed postgres spec after switchover")
	if got := currentDatabase.RuntimeID; got != databaseTarget.ID {
		t.Fatalf("expected owned managed postgres runtime %q, got %q", databaseTarget.ID, got)
	}
	if got := currentDatabase.FailoverTargetRuntimeID; got != databaseSource.ID {
		t.Fatalf("expected owned managed postgres failover runtime %q, got %q", databaseSource.ID, got)
	}
	if len(app.BackingServices) != 1 || app.BackingServices[0].Spec.Postgres == nil {
		t.Fatalf("expected one managed postgres backing service, got %+v", app.BackingServices)
	}
	if got := app.BackingServices[0].Spec.Postgres.RuntimeID; got != databaseTarget.ID {
		t.Fatalf("expected backing service postgres runtime %q, got %q", databaseTarget.ID, got)
	}
	if got := app.BackingServices[0].Spec.Postgres.FailoverTargetRuntimeID; got != databaseSource.ID {
		t.Fatalf("expected backing service postgres failover runtime %q, got %q", databaseSource.ID, got)
	}
}

func TestFailoverOperationPreservesManagedPostgresPlacement(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Failover Postgres Continuity")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "target-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: sourceRuntime.ID,
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
		},
		Failover: &model.AppFailoverSpec{
			TargetRuntimeID: targetRuntime.ID,
			Auto:            true,
		},
	})
	mustNoErr(t, err)

	failoverSpec := FailoverDesiredSpec(app, targetRuntime.ID)
	testkit.Require(t, failoverSpec != nil, "expected failover desired spec")
	testkit.Requiref(t, failoverSpec.RuntimeID == targetRuntime.ID, "expected failover desired runtime %q, got %q", targetRuntime.ID, failoverSpec.RuntimeID)
	if failoverSpec.Failover != nil {
		t.Fatalf("expected failover desired spec to consume app failover config, got %+v", failoverSpec.Failover)
	}
	testkit.Require(t, failoverSpec.Postgres != nil, "expected failover desired postgres spec")
	if got := failoverSpec.Postgres.RuntimeID; got != sourceRuntime.ID {
		t.Fatalf("expected failover desired postgres runtime %q, got %q", sourceRuntime.ID, got)
	}

	op, err := s.CreateOperation(model.Operation{
		TenantID: tenant.ID,
		Type:     model.OperationTypeFailover,
		AppID:    app.ID,
	})
	mustNoErr(t, err)

	if _, err := s.CompleteManagedOperationWithResult(op.ID, "/tmp/demo-failover.yaml", "failed over", failoverSpec, nil); err != nil {
		t.Fatalf("complete failover operation: %v", err)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	if got := app.Spec.RuntimeID; got != targetRuntime.ID {
		t.Fatalf("expected app runtime %q after failover, got %q", targetRuntime.ID, got)
	}
	if app.Spec.Failover != nil {
		t.Fatalf("expected app failover config to be consumed after failover, got %+v", app.Spec.Failover)
	}
	if app.Spec.Postgres != nil {
		t.Fatalf("expected app spec postgres to remain externalized, got %+v", app.Spec.Postgres)
	}
	if got := app.Status.Phase; got != "failed-over" {
		t.Fatalf("expected failed-over phase, got %q", got)
	}
	if got := app.Status.CurrentRuntimeID; got != targetRuntime.ID {
		t.Fatalf("expected current runtime %q, got %q", targetRuntime.ID, got)
	}

	currentDatabase := OwnedManagedPostgresSpec(app)
	testkit.Require(t, currentDatabase != nil, "expected managed postgres spec after failover")
	if got := currentDatabase.RuntimeID; got != sourceRuntime.ID {
		t.Fatalf("expected managed postgres runtime to stay pinned to %q, got %q", sourceRuntime.ID, got)
	}
	if got := currentDatabase.Instances; got != 1 {
		t.Fatalf("expected managed postgres instances 1, got %d", got)
	}
	if len(app.BackingServices) != 1 || app.BackingServices[0].Spec.Postgres == nil {
		t.Fatalf("expected one managed postgres backing service, got %+v", app.BackingServices)
	}
	if got := app.BackingServices[0].Spec.Postgres.RuntimeID; got != sourceRuntime.ID {
		t.Fatalf("expected backing service postgres runtime %q, got %q", sourceRuntime.ID, got)
	}
}

func TestFailoverOperationConsumesManagedPostgresContinuityTarget(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Failover Continuity Consume")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "target-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: sourceRuntime.ID,
		Postgres: &model.AppPostgresSpec{
			Database:                         "demo",
			RuntimeID:                        sourceRuntime.ID,
			FailoverTargetRuntimeID:          targetRuntime.ID,
			Instances:                        2,
			SynchronousReplicas:              1,
			PrimaryPlacementPendingRebalance: true,
		},
		Failover: &model.AppFailoverSpec{
			TargetRuntimeID: targetRuntime.ID,
			Auto:            true,
		},
	})
	mustNoErr(t, err)

	failoverSpec := FailoverDesiredSpec(app, targetRuntime.ID)
	testkit.Require(t, failoverSpec != nil, "expected failover desired spec")
	if failoverSpec.Failover != nil {
		t.Fatalf("expected failover desired spec to consume app failover config, got %+v", failoverSpec.Failover)
	}
	testkit.Require(t, failoverSpec.Postgres != nil, "expected failover desired postgres spec")
	if got := failoverSpec.Postgres.RuntimeID; got != targetRuntime.ID {
		t.Fatalf("expected failover desired postgres runtime %q, got %q", targetRuntime.ID, got)
	}
	if got := failoverSpec.Postgres.FailoverTargetRuntimeID; got != "" {
		t.Fatalf("expected failover desired postgres target to be cleared, got %q", got)
	}
	if got := failoverSpec.Postgres.Instances; got != 1 {
		t.Fatalf("expected failover desired postgres instances 1, got %d", got)
	}
	if got := failoverSpec.Postgres.SynchronousReplicas; got != 0 {
		t.Fatalf("expected failover desired postgres synchronous replicas 0, got %d", got)
	}
	testkit.Requiref(t, !failoverSpec.Postgres.PrimaryPlacementPendingRebalance, "expected failover desired postgres pending rebalance to clear, got %+v", failoverSpec.Postgres)

	op, err := s.CreateOperation(model.Operation{
		TenantID: tenant.ID,
		Type:     model.OperationTypeFailover,
		AppID:    app.ID,
	})
	mustNoErr(t, err)

	if _, err := s.CompleteManagedOperationWithResult(op.ID, "/tmp/demo-failover.yaml", "failed over", failoverSpec, nil); err != nil {
		t.Fatalf("complete failover operation: %v", err)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	if app.Spec.Failover != nil {
		t.Fatalf("expected app failover config to be consumed after failover, got %+v", app.Spec.Failover)
	}
	currentDatabase := OwnedManagedPostgresSpec(app)
	testkit.Require(t, currentDatabase != nil, "expected managed postgres spec after failover")
	if got := currentDatabase.RuntimeID; got != targetRuntime.ID {
		t.Fatalf("expected managed postgres runtime %q after failover, got %q", targetRuntime.ID, got)
	}
	if got := currentDatabase.FailoverTargetRuntimeID; got != "" {
		t.Fatalf("expected managed postgres failover target to be cleared, got %q", got)
	}
	if got := currentDatabase.Instances; got != 1 {
		t.Fatalf("expected managed postgres instances 1 after failover, got %d", got)
	}
	if got := currentDatabase.SynchronousReplicas; got != 0 {
		t.Fatalf("expected managed postgres synchronous replicas 0 after failover, got %d", got)
	}
	testkit.Requiref(t, !currentDatabase.PrimaryPlacementPendingRebalance, "expected managed postgres pending rebalance to clear after failover, got %+v", currentDatabase)
	if len(app.BackingServices) != 1 || app.BackingServices[0].Spec.Postgres == nil {
		t.Fatalf("expected one managed postgres backing service, got %+v", app.BackingServices)
	}
	if got := app.BackingServices[0].Spec.Postgres.RuntimeID; got != targetRuntime.ID {
		t.Fatalf("expected backing service postgres runtime %q, got %q", targetRuntime.ID, got)
	}
	if got := app.BackingServices[0].Spec.Postgres.FailoverTargetRuntimeID; got != "" {
		t.Fatalf("expected backing service postgres target to be cleared, got %q", got)
	}
}

func TestOwnedManagedPostgresSpecPreservesPendingPlacementWhileFailoverEnabled(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Postgres Pending Rebalance")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "target", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database:                         "demo",
			Password:                         "secret",
			RuntimeID:                        sourceRuntime.ID,
			FailoverTargetRuntimeID:          targetRuntime.ID,
			Instances:                        2,
			SynchronousReplicas:              1,
			PrimaryPlacementPendingRebalance: true,
		},
	})
	mustNoErr(t, err)

	currentDatabase := OwnedManagedPostgresSpec(app)
	testkit.Require(t, currentDatabase != nil, "expected owned managed postgres spec")
	testkit.Requiref(t, currentDatabase.PrimaryPlacementPendingRebalance, "expected pending placement hold to survive normalization, got %+v", currentDatabase)
}

func TestOwnedManagedPostgresSpecUsesBoundServiceWhenOwnerMissing(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:       "app_123",
		Name:     "demo",
		TenantID: "tenant_123",
		Spec: model.AppSpec{
			RuntimeID: "runtime_a",
		},
		Bindings: []model.ServiceBinding{{
			ID:        "binding_123",
			AppID:     "app_123",
			ServiceID: "svc_pg",
		}},
		BackingServices: []model.BackingService{{
			ID:          "svc_pg",
			Name:        "demo-db",
			Type:        model.BackingServiceTypePostgres,
			Provisioner: model.BackingServiceProvisionerManaged,
			Status:      model.BackingServiceStatusActive,
			Spec: model.BackingServiceSpec{
				Postgres: &model.AppPostgresSpec{
					Database:    "demo",
					User:        "demo",
					ServiceName: "demo-postgres",
					RuntimeID:   "runtime_a",
				},
			},
		}},
	}

	currentDatabase := OwnedManagedPostgresSpec(app)
	testkit.Require(t, currentDatabase != nil, "expected bound managed postgres spec")
	testkit.Requiref(t, !(currentDatabase.Database != "demo" || currentDatabase.User != "demo" || currentDatabase.ServiceName != "demo-postgres"), "unexpected bound managed postgres spec %+v", currentDatabase)

	target, err := ManagedPostgresOperationTargetForApp(app, "")
	mustNoErr(t, err)
	testkit.Require(t, target != nil, "expected operation target for bound managed postgres")
	testkit.Requiref(t, target.ServiceID == "svc_pg", "expected service target svc_pg, got %+v", target)
	testkit.Requiref(t, !target.AppOwned, "expected missing owner_app_id target to use bound-service operation path, got %+v", target)
}

func TestApplyDesiredSpecUpdatesBoundManagedPostgresWhenOwnerMissing(t *testing.T) {
	t.Parallel()

	state := &storeProjection{
		Apps: []model.App{{
			ID:        "app_123",
			Name:      "demo",
			TenantID:  "tenant_123",
			ProjectID: "project_123",
			Spec:      model.AppSpec{RuntimeID: "runtime_a"},
		}},
		BackingServices: []model.BackingService{{
			ID:        "svc_pg",
			TenantID:  "tenant_123",
			ProjectID: "project_123",
			// This is the legacy shape that caused the production failure.
			OwnerAppID:  "",
			Name:        "demo-db",
			Type:        model.BackingServiceTypePostgres,
			Provisioner: model.BackingServiceProvisionerManaged,
			Status:      model.BackingServiceStatusActive,
			Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{
				Database:    "demo",
				User:        "demo",
				Password:    "secret",
				ServiceName: "demo-postgres",
				RuntimeID:   "runtime_a",
				Resources:   &model.ResourceSpec{CPUMilliCores: 150, MemoryMebibytes: 1024, MemoryLimitMebibytes: 1536},
			}},
		}},
		ServiceBindings: []model.ServiceBinding{{
			ID:        "binding_123",
			TenantID:  "tenant_123",
			AppID:     "app_123",
			ServiceID: "svc_pg",
			Alias:     "postgres",
		}},
	}
	desired := &model.AppSpec{
		RuntimeID: "runtime_a",
		Postgres: &model.AppPostgresSpec{
			Database:    "demo",
			User:        "demo",
			Password:    "secret",
			ServiceName: "demo-postgres",
			RuntimeID:   "runtime_a",
			Resources:   &model.ResourceSpec{CPUMilliCores: 150, MemoryMebibytes: 128, MemoryLimitMebibytes: 1536},
		},
	}

	mustNoErr(t, applyDesiredSpecBackingServicesState(state, &state.Apps[0], desired))
	if desired.Postgres != nil {
		t.Fatalf("expected backing-service postgres spec to be consumed, got %+v", desired.Postgres)
	}
	got := state.BackingServices[0].Spec.Postgres.Resources
	testkit.Requiref(t, !(got == nil || got.MemoryMebibytes != 128 || got.MemoryLimitMebibytes != 1536), "expected bound service memory request to update, got %+v", got)
}

func TestOverlayDesiredManagedPostgresUpdatesBoundServiceWhenOwnerMissing(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:       "app_123",
		Name:     "demo",
		TenantID: "tenant_123",
		Spec: model.AppSpec{
			RuntimeID: "runtime_a",
			Postgres: &model.AppPostgresSpec{
				Database:  "demo",
				User:      "demo",
				Password:  "secret",
				RuntimeID: "runtime_a",
				Resources: &model.ResourceSpec{CPUMilliCores: 150, MemoryMebibytes: 128, MemoryLimitMebibytes: 1536},
			},
		},
		Bindings: []model.ServiceBinding{{AppID: "app_123", ServiceID: "svc_pg"}},
		BackingServices: []model.BackingService{{
			ID: "svc_pg", Name: "demo-db", Type: model.BackingServiceTypePostgres,
			Provisioner: model.BackingServiceProvisionerManaged, Status: model.BackingServiceStatusActive,
			Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{
				Database: "demo", User: "demo", Password: "secret", RuntimeID: "runtime_a",
				Resources: &model.ResourceSpec{CPUMilliCores: 150, MemoryMebibytes: 1024, MemoryLimitMebibytes: 1536},
			}},
		}},
	}

	got, err := OverlayDesiredManagedPostgres(app)
	mustNoErr(t, err)
	if got.Spec.Postgres != nil {
		t.Fatalf("expected postgres app spec to be consumed, got %+v", got.Spec.Postgres)
	}
	resources := got.BackingServices[0].Spec.Postgres.Resources
	testkit.Requiref(t, !(resources == nil || resources.MemoryMebibytes != 128 || resources.MemoryLimitMebibytes != 1536), "expected bound service memory request to update, got %+v", resources)
}

func TestMigrateOperationRejectsExternalRuntimeWhenAppHasBoundManagedPostgres(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Bound Managed Postgres")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	externalRuntime, _, err := s.CreateRuntime(tenant.ID, "target", model.RuntimeTypeExternalOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: sourceRuntime.ID,
	})
	mustNoErr(t, err)
	service, err := s.CreateBackingService(tenant.ID, project.ID, "shared-db", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	})
	mustNoErr(t, err)
	if _, err := s.BindBackingService(tenant.ID, app.ID, service.ID, "", nil); err != nil {
		t.Fatalf("bind backing service: %v", err)
	}

	if _, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeMigrate,
		AppID:           app.ID,
		TargetRuntimeID: externalRuntime.ID,
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected invalid input for external runtime with bound managed postgres, got %v", err)
	}
}

func TestSharedNodeKeyBootstrapsMultipleNodesAndCanBeRevoked(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Shared Nodes")

	key, secret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	testkit.Require(t, !(key.ID == "" || secret == ""), "expected node key secret")
	testkit.Require(t, key.Hash == "", "expected redacted node key hash")

	issuedKey, nodeA, runtimeKeyA, err := s.BootstrapNode(secret, "worker", "https://a.example.com", map[string]string{"zone": "a"}, "", "")
	mustNoErr(t, err)
	testkit.Requiref(t, issuedKey.ID == key.ID, "expected issued key id %s, got %s", key.ID, issuedKey.ID)
	testkit.Require(t, runtimeKeyA != "", "expected first runtime key")
	testkit.Requiref(t, nodeA.NodeKeyID == key.ID, "expected nodeA NodeKeyID=%s, got %s", key.ID, nodeA.NodeKeyID)
	testkit.Requiref(t, nodeA.Name == "worker", "expected first node name worker, got %s", nodeA.Name)

	_, nodeB, runtimeKeyB, err := s.BootstrapNode(secret, "worker", "https://b.example.com", map[string]string{"zone": "b"}, "", "")
	mustNoErr(t, err)
	testkit.Require(t, runtimeKeyB != "", "expected second runtime key")
	testkit.Require(t, nodeB.ID != nodeA.ID, "expected distinct node ids")
	testkit.Requiref(t, nodeB.Name == "worker-2", "expected second node name worker-2, got %s", nodeB.Name)

	keys, err := s.ListNodeKeys(tenant.ID, false)
	mustNoErr(t, err)
	if len(keys) != 1 {
		t.Fatalf("expected 1 node key, got %d", len(keys))
	}
	testkit.Require(t, keys[0].LastUsedAt != nil, "expected node key last_used_at to be populated")

	nodes, err := s.ListNodes(tenant.ID, false)
	mustNoErr(t, err)
	if len(nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(nodes))
	}

	revoked, err := s.RevokeNodeKey(key.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(revoked.Status != model.NodeKeyStatusRevoked || revoked.RevokedAt == nil), "expected revoked node key, got %+v", revoked)

	_, _, _, err = s.BootstrapNode(secret, "worker", "https://c.example.com", nil, "", "")
	testkit.Requiref(t, errors.Is(err, ErrConflict), "expected ErrConflict after revoke, got %v", err)
}

func TestNodeAndKeyDefaultsWhenNamesAreOmitted(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	clusterTenant := mustCreateTenant(t, s, "Cluster Tenant")
	clusterKey, clusterSecret, err := s.CreateNodeKey(clusterTenant.ID, "")
	mustNoErr(t, err)
	testkit.Requiref(t, clusterKey.Label == "default", "expected default node key label, got %q", clusterKey.Label)
	_, clusterRuntime, err := s.BootstrapClusterNode(clusterSecret, "", "https://cluster.example.com", nil, "", "")
	mustNoErr(t, err)
	testkit.Requiref(t, clusterRuntime.Name == "node", "expected default cluster runtime name node, got %q", clusterRuntime.Name)
	testkit.Requiref(t, clusterRuntime.AccessMode == model.RuntimeAccessModePrivate, "expected private access mode for joined cluster runtime, got %q", clusterRuntime.AccessMode)

	externalTenant := mustCreateTenant(t, s, "External Tenant")
	_, externalSecret, err := s.CreateNodeKey(externalTenant.ID, "")
	mustNoErr(t, err)
	_, externalRuntime, runtimeKey, err := s.BootstrapNode(externalSecret, "", "https://external.example.com", nil, "", "")
	mustNoErr(t, err)
	testkit.Require(t, runtimeKey != "", "expected runtime key from bootstrap node")
	testkit.Requiref(t, externalRuntime.Name == "node", "expected default external runtime name node, got %q", externalRuntime.Name)
	testkit.Requiref(t, externalRuntime.AccessMode == model.RuntimeAccessModePrivate, "expected private access mode for joined external runtime, got %q", externalRuntime.AccessMode)

	enrollTenant := mustCreateTenant(t, s, "Enroll Tenant")
	_, enrollSecret, err := s.CreateEnrollmentToken(enrollTenant.ID, "worker", time.Hour)
	mustNoErr(t, err)
	enrolledRuntime, enrolledKey, err := s.ConsumeEnrollmentToken(enrollSecret, "", "https://enroll.example.com", nil, "", "")
	mustNoErr(t, err)
	testkit.Require(t, enrolledKey != "", "expected runtime key from enrollment")
	testkit.Requiref(t, enrolledRuntime.Name == "node", "expected default enrolled runtime name node, got %q", enrolledRuntime.Name)
	testkit.Requiref(t, enrolledRuntime.AccessMode == model.RuntimeAccessModePrivate, "expected private access mode for enrolled runtime, got %q", enrolledRuntime.AccessMode)
}

func TestEnsureDefaultProjectReusesExistingProject(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Default Project Tenant")

	projectA, err := s.EnsureDefaultProject(tenant.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, projectA.Name == "default", "expected default project name, got %q", projectA.Name)
	testkit.Requiref(t, projectA.Description == "default project", "expected default project description, got %q", projectA.Description)

	projectB, err := s.EnsureDefaultProject(tenant.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, projectA.ID == projectB.ID, "expected same default project id, got %s and %s", projectA.ID, projectB.ID)

	projects, err := s.ListProjects(tenant.ID)
	mustNoErr(t, err)
	if len(projects) != 1 {
		t.Fatalf("expected 1 project after ensure default project, got %d", len(projects))
	}
}

func TestCreateAppConvertsInlinePostgresToBackingService(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Stateful Create")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	cap := model.DefaultManagedPostgresBillingResources()
	cap.CPUMilliCores += model.DefaultManagedAppCPUMilliCores
	if _, err := s.UpdateTenantBilling(tenant.ID, cap); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "root",
			Password: "secret",
		},
	})
	mustNoErr(t, err)

	testkit.Require(t, app.Spec.Postgres == nil, "expected inline postgres to be removed from app spec")
	if len(app.BackingServices) != 1 {
		t.Fatalf("expected 1 backing service, got %d", len(app.BackingServices))
	}
	if len(app.Bindings) != 1 {
		t.Fatalf("expected 1 binding, got %d", len(app.Bindings))
	}
	service := app.BackingServices[0]
	testkit.Requiref(t, service.OwnerAppID == app.ID, "expected owner_app_id=%s, got %s", app.ID, service.OwnerAppID)
	testkit.Require(t, service.Spec.Postgres != nil, "expected postgres backing service spec")
	if got := service.Spec.Postgres.Database; got != "demo" {
		t.Fatalf("expected database demo, got %q", got)
	}
	if got := service.Spec.Postgres.RuntimeID; got != app.Spec.RuntimeID {
		t.Fatalf("expected postgres runtime %q, got %q", app.Spec.RuntimeID, got)
	}
	if got := service.Spec.Postgres.Image; got != "" {
		t.Fatalf("expected official postgres image to be stripped, got %q", got)
	}
	if got := service.Spec.Postgres.Instances; got != 1 {
		t.Fatalf("expected default postgres instances 1, got %d", got)
	}
	if got := service.Spec.Postgres.SynchronousReplicas; got != 0 {
		t.Fatalf("expected default synchronous replicas 0 for single-instance postgres, got %d", got)
	}
	if got := app.Bindings[0].Env["DB_HOST"]; got != service.Spec.Postgres.ServiceName {
		t.Fatalf("expected binding DB_HOST=%q, got %q", service.Spec.Postgres.ServiceName, got)
	}

	persisted, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Require(t, persisted.Spec.Postgres == nil, "expected persisted app spec without inline postgres")
	if len(persisted.BackingServices) != 1 || len(persisted.Bindings) != 1 {
		t.Fatalf("expected persisted backing resources, got services=%d bindings=%d", len(persisted.BackingServices), len(persisted.Bindings))
	}
}

func TestCreateAppGeneratesManagedPostgresPasswordWhenMissing(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Stateful Create Password")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.DefaultManagedPostgresBillingResources()); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "root",
		},
	})
	mustNoErr(t, err)
	if len(app.BackingServices) != 1 {
		t.Fatalf("expected 1 backing service, got %d", len(app.BackingServices))
	}
	testkit.Require(t, app.BackingServices[0].Spec.Postgres != nil, "expected postgres backing service spec")
	if got := strings.TrimSpace(app.BackingServices[0].Spec.Postgres.Password); got == "" {
		t.Fatal("expected managed postgres password to be generated")
	}
	if got := strings.TrimSpace(app.Bindings[0].Env["DB_PASSWORD"]); got == "" {
		t.Fatal("expected binding DB_PASSWORD to be generated")
	}
}

func TestCreateAppRejectsReservedCNPGPostgresUser(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Stateful Create Validation")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")

	_, err := s.CreateApp(tenant.ID, project.ID, "fugue-web", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Image:    "postgres:16-alpine",
			User:     "postgres",
			Password: "secret",
		},
	})
	testkit.Requiref(t, errors.Is(err, ErrInvalidInput), "expected ErrInvalidInput, got %v", err)
}

func TestDeployOperationConvertsInlinePostgresToBackingServiceOnComplete(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Stateful Deploy")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:    750,
		MemoryMebibytes:  1536,
		StorageGibibytes: 30,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}

	desiredSpec := app.Spec
	desiredSpec.Postgres = &model.AppPostgresSpec{
		Image:    "postgres:17.6-alpine",
		Database: "demo",
		User:     "root",
		Password: "secret",
	}

	op, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &desiredSpec,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected deploy operation")
	}

	completed, err := s.CompleteManagedOperation(op.ID, "/tmp/demo.yaml", "deployed")
	mustNoErr(t, err)
	testkit.Require(t, completed.DesiredSpec != nil, "expected desired spec on completed operation")
	testkit.Require(t, completed.DesiredSpec.Postgres == nil, "expected completed operation desired spec without inline postgres")

	persisted, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Require(t, persisted.Spec.Postgres == nil, "expected persisted app spec without inline postgres after deploy")
	if len(persisted.BackingServices) != 1 {
		t.Fatalf("expected 1 backing service after deploy, got %d", len(persisted.BackingServices))
	}
	if len(persisted.Bindings) != 1 {
		t.Fatalf("expected 1 binding after deploy, got %d", len(persisted.Bindings))
	}
	testkit.Require(t, persisted.BackingServices[0].Spec.Postgres != nil, "expected postgres backing service spec after deploy")
	if got := persisted.BackingServices[0].Spec.Postgres.Database; got != "demo" {
		t.Fatalf("expected database demo after deploy, got %q", got)
	}
	if got := persisted.BackingServices[0].Spec.Postgres.RuntimeID; got != app.Spec.RuntimeID {
		t.Fatalf("expected postgres runtime %q after deploy, got %q", app.Spec.RuntimeID, got)
	}
	if got := persisted.BackingServices[0].Spec.Postgres.Image; got != "" {
		t.Fatalf("expected official postgres image to be stripped after deploy, got %q", got)
	}
}

func TestCreateDeployOperationGeneratesManagedPostgresPasswordWhenMissing(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Stateful Deploy Password")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	cap := model.DefaultManagedPostgresBillingResources()
	cap.CPUMilliCores += model.DefaultManagedAppCPUMilliCores
	if _, err := s.UpdateTenantBilling(tenant.ID, cap); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}

	desiredSpec := app.Spec
	desiredSpec.Postgres = &model.AppPostgresSpec{
		Database: "demo",
		User:     "root",
	}

	op, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &desiredSpec,
	})
	mustNoErr(t, err)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec on deploy operation, got %+v", op.DesiredSpec)
	}
	if got := strings.TrimSpace(op.DesiredSpec.Postgres.Password); got == "" {
		t.Fatal("expected deploy operation to persist a generated managed postgres password")
	}
	generatedPassword := op.DesiredSpec.Postgres.Password
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected deploy operation")
	}
	if _, err := s.CompleteManagedOperation(op.ID, "/tmp/demo.yaml", "deployed"); err != nil {
		t.Fatalf("complete deploy operation: %v", err)
	}

	persisted, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	redeploySpec := persisted.Spec
	redeploySpec.Postgres = &model.AppPostgresSpec{
		Database: "demo",
		User:     "root",
	}
	redeployOp, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &redeploySpec,
	})
	mustNoErr(t, err)
	if redeployOp.DesiredSpec == nil || redeployOp.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec on redeploy operation, got %+v", redeployOp.DesiredSpec)
	}
	if got := redeployOp.DesiredSpec.Postgres.Password; got != generatedPassword {
		t.Fatalf("expected redeploy to reuse generated password %q, got %q", generatedPassword, got)
	}
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim redeploy operation: %v", err)
	} else if !found {
		t.Fatal("expected redeploy operation")
	}
	if _, err := s.CompleteManagedOperation(redeployOp.ID, "/tmp/demo.yaml", "redeployed"); err != nil {
		t.Fatalf("complete redeploy operation: %v", err)
	}
	persisted, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	if len(persisted.BackingServices) != 1 || persisted.BackingServices[0].Spec.Postgres == nil {
		t.Fatalf("expected one postgres backing service after redeploy, got %+v", persisted.BackingServices)
	}
	if got := persisted.BackingServices[0].Spec.Postgres.Password; got != generatedPassword {
		t.Fatalf("expected persisted postgres password %q after redeploy, got %q", generatedPassword, got)
	}
}

func TestDeployOperationRejectsReservedCNPGPostgresUser(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Stateful Deploy Validation")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)

	desiredSpec := app.Spec
	desiredSpec.Postgres = &model.AppPostgresSpec{
		User:     "postgres",
		Password: "secret",
	}

	_, err = s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &desiredSpec,
	})
	testkit.Requiref(t, errors.Is(err, ErrInvalidInput), "expected ErrInvalidInput, got %v", err)
}

func TestCreateAppRejectsManagedPostgresFailoverTargetMatchingPrimary(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Stateful Failover Validation")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")

	_, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			FailoverTargetRuntimeID: "runtime_managed_shared",
			Password:                "secret",
		},
	})
	testkit.Requiref(t, errors.Is(err, ErrInvalidInput), "expected ErrInvalidInput, got %v", err)
}

func TestBootstrapNodeReusesRuntimeByFingerprint(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Machine Reuse")
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)

	_, runtimeA, runtimeKeyA, err := s.BootstrapNode(nodeSecret, "worker", "https://a.example.com", map[string]string{"zone": "a"}, "alicehk2", "fingerprint-1")
	mustNoErr(t, err)
	_, runtimeB, runtimeKeyB, err := s.BootstrapNode(nodeSecret, "worker", "https://b.example.com", map[string]string{"zone": "b"}, "alicehk2-renamed", "fingerprint-1")
	mustNoErr(t, err)

	testkit.Requiref(t, runtimeA.ID == runtimeB.ID, "expected same runtime id, got %s and %s", runtimeA.ID, runtimeB.ID)
	testkit.Require(t, runtimeKeyA != runtimeKeyB, "expected runtime key rotation on machine re-bootstrap")
	testkit.Requiref(t, runtimeB.Endpoint == "https://b.example.com", "expected updated runtime endpoint, got %q", runtimeB.Endpoint)
	testkit.Requiref(t, runtimeB.MachineName == "alicehk2-renamed", "expected updated machine_name, got %q", runtimeB.MachineName)
	testkit.Requiref(t, runtimeB.ConnectionMode == model.MachineConnectionModeAgent, "expected agent connection mode, got %q", runtimeB.ConnectionMode)
	testkit.Require(t, !(runtimeB.FingerprintPrefix == "" || runtimeB.FingerprintHash == ""), "expected fingerprint metadata on reused runtime")

	nodes, err := s.ListNodes(tenant.ID, false)
	mustNoErr(t, err)
	if len(nodes) != 1 {
		t.Fatalf("expected 1 compatibility node runtime, got %d", len(nodes))
	}
}

func TestListRuntimesByNodeKey(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Node Key Usage")
	key, nodeSecret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)

	if _, _, _, err := s.BootstrapNode(nodeSecret, "worker-a", "https://a.example.com", nil, "worker-a", "fingerprint-a"); err != nil {
		t.Fatalf("bootstrap machine a: %v", err)
	}
	if _, _, _, err := s.BootstrapNode(nodeSecret, "worker-b", "https://b.example.com", nil, "worker-b", "fingerprint-b"); err != nil {
		t.Fatalf("bootstrap machine b: %v", err)
	}

	runtimes, err := s.ListRuntimesByNodeKey(key.ID, tenant.ID, false)
	mustNoErr(t, err)
	if len(runtimes) != 2 {
		t.Fatalf("expected 2 runtimes for node key, got %d", len(runtimes))
	}
}

func TestEnsurePlatformMachineForClusterNodeReusesSeededBootstrapMachine(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	seeded, err := s.EnsurePlatformMachineForClusterNode(
		"gcp1",
		"203.0.113.10",
		map[string]string{"node-role.kubernetes.io/control-plane": ""},
		"gcp1",
		"machine-id-gcp1",
	)
	mustNoErr(t, err)
	testkit.Requiref(t, seeded.Scope == model.MachineScopePlatformNode, "expected seeded machine scope %q, got %q", model.MachineScopePlatformNode, seeded.Scope)
	testkit.Requiref(t, strings.TrimSpace(seeded.NodeKeyID) == "", "expected seeded machine to have no node key id, got %q", seeded.NodeKeyID)
	testkit.Requiref(t, seeded.Policy.DesiredControlPlaneRole == model.MachineControlPlaneRoleMember, "expected seeded control-plane role %q, got %q", model.MachineControlPlaneRoleMember, seeded.Policy.DesiredControlPlaneRole)

	key, secret, err := s.CreateScopedNodeKey("", "bootstrap-control-plane", model.NodeKeyScopePlatformNode)
	mustNoErr(t, err)

	returnedKey, attached, runtimeObj, err := s.BootstrapClusterAttachment(
		secret,
		"gcp1",
		"https://gcp1.example.com",
		map[string]string{"node-role.kubernetes.io/control-plane": ""},
		"gcp1-renamed",
		"machine-id-gcp1",
	)
	mustNoErr(t, err)
	testkit.Requiref(t, runtimeObj == nil, "expected no runtime for platform machine attach, got %#v", runtimeObj)
	testkit.Requiref(t, returnedKey.ID == key.ID, "expected returned key id %q, got %q", key.ID, returnedKey.ID)
	testkit.Requiref(t, attached.ID == seeded.ID, "expected attach to reuse machine %q, got %q", seeded.ID, attached.ID)
	testkit.Requiref(t, attached.NodeKeyID == key.ID, "expected attached machine node key id %q, got %q", key.ID, attached.NodeKeyID)
	testkit.Requiref(t, attached.Name == "gcp1-renamed", "expected attached machine name to update, got %q", attached.Name)

	machines, err := s.ListMachines("", true)
	mustNoErr(t, err)
	if len(machines) != 1 {
		t.Fatalf("expected 1 platform machine after attach, got %d", len(machines))
	}
}

func TestEnsurePlatformMachineForClusterNodePreservesEditedDefaultPolicy(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	seeded, err := s.EnsurePlatformMachineForClusterNode(
		"gcp1",
		"203.0.113.10",
		map[string]string{"node-role.kubernetes.io/control-plane": ""},
		"gcp1",
		"machine-id-gcp1",
	)
	mustNoErr(t, err)

	time.Sleep(10 * time.Millisecond)

	edited, err := s.SetMachinePolicyByClusterNodeName("gcp1", model.MachinePolicy{
		AllowBuilds:             false,
		AllowSharedPool:         false,
		DesiredControlPlaneRole: model.MachineControlPlaneRoleNone,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, edited.UpdatedAt.After(seeded.UpdatedAt), "expected edited machine updated_at to advance, seeded=%s edited=%s", seeded.UpdatedAt, edited.UpdatedAt)

	preserved, err := s.EnsurePlatformMachineForClusterNode(
		"gcp1",
		"203.0.113.10",
		map[string]string{
			"node-role.kubernetes.io/control-plane": "",
			runtimepkg.BuildNodeLabelKey:            runtimepkg.BuildNodeLabelValue,
			runtimepkg.SharedPoolLabelKey:           runtimepkg.SharedPoolLabelValue,
		},
		"gcp1",
		"machine-id-gcp1",
	)
	mustNoErr(t, err)
	testkit.Requiref(t, preserved.ID == seeded.ID, "expected refresh to reuse machine %q, got %q", seeded.ID, preserved.ID)
	testkit.Requiref(t, !preserved.Policy.AllowBuilds, "expected edited builds to remain disabled, got %#v", preserved.Policy)
	testkit.Requiref(t, !preserved.Policy.AllowSharedPool, "expected edited shared-pool to remain disabled, got %#v", preserved.Policy)
}

func TestBootstrapClusterNodeSeedsMachinePolicyFromJoinLabels(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Builder Tenant")
	_, secret, err := s.CreateNodeKey(tenant.ID, "builder")
	mustNoErr(t, err)

	labels := map[string]string{
		runtimepkg.BuildNodeLabelKey:          runtimepkg.BuildNodeLabelValue,
		runtimepkg.ControlPlaneDesiredRoleKey: model.MachineControlPlaneRoleCandidate,
	}

	_, runtimeObj, err := s.BootstrapClusterNode(
		secret,
		"builder-1",
		"https://builder-1.example.com",
		labels,
		"builder-1",
		"builder-1-fingerprint",
	)
	mustNoErr(t, err)

	machine, err := s.GetMachineByClusterNodeName(runtimeObj.ClusterNodeName)
	mustNoErr(t, err)
	testkit.Requiref(t, machine.Policy.AllowBuilds, "expected machine builds enabled from join labels, got %#v", machine.Policy)
	testkit.Requiref(t, machine.Policy.DesiredControlPlaneRole == model.MachineControlPlaneRoleCandidate, "expected desired control-plane role %q, got %q", model.MachineControlPlaneRoleCandidate, machine.Policy.DesiredControlPlaneRole)
}

func TestBootstrapClusterNodeSeedsEdgeOnlyMachinePolicyFromJoinLabels(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Edge Tenant")
	_, secret, err := s.CreateNodeKey(tenant.ID, "edge")
	mustNoErr(t, err)

	_, runtimeObj, err := s.BootstrapClusterNode(
		secret,
		"edge-1",
		"https://edge-1.example.com",
		map[string]string{runtimepkg.EdgeRoleLabelKey: runtimepkg.NodeRoleLabelValue},
		"edge-1",
		"edge-1-fingerprint",
	)
	mustNoErr(t, err)

	machine, err := s.GetMachineByClusterNodeName(runtimeObj.ClusterNodeName)
	mustNoErr(t, err)
	testkit.Requiref(t, !machine.Policy.AllowAppRuntime, "expected edge-only join labels to disable app runtime, got %#v", machine.Policy)
	testkit.Requiref(t, machine.Policy.AllowEdge, "expected edge role enabled from join labels, got %#v", machine.Policy)
	if got := model.MachinePolicyDedicatedMode(machine.Policy); got != model.MachineDedicatedModeEdge {
		t.Fatalf("expected dedicated edge mode, got %q from %#v", got, machine.Policy)
	}
}

func TestRuntimeSharingGrantControlsVisibilityAndUsage(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	owner := mustCreateTenant(t, s, "Runtime Owner")
	grantee := mustCreateTenant(t, s, "Runtime Grantee")
	project := mustCreateProject(t, s, grantee.ID, "shared-apps", "")
	_, nodeSecret, err := s.CreateNodeKey(owner.ID, "default")
	mustNoErr(t, err)
	_, runtimeObj, err := s.BootstrapClusterNode(nodeSecret, "shared-worker", "https://shared-worker.example.com", nil, "", "")
	mustNoErr(t, err)

	visible, err := s.RuntimeVisibleToTenant(runtimeObj.ID, grantee.ID, false)
	mustNoErr(t, err)
	testkit.Require(t, !visible, "expected runtime to be hidden before grant")
	if _, err := s.CreateApp(grantee.ID, project.ID, "before-share", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound before grant, got %v", err)
	}
	if _, err := s.ReserveProjectRuntime(project.ID, runtimeObj.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound reserving hidden runtime before grant, got %v", err)
	}

	grant, err := s.GrantRuntimeAccess(runtimeObj.ID, owner.ID, grantee.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(grant.RuntimeID != runtimeObj.ID || grant.TenantID != grantee.ID), "unexpected runtime grant: %+v", grant)

	visible, err = s.RuntimeVisibleToTenant(runtimeObj.ID, grantee.ID, false)
	mustNoErr(t, err)
	testkit.Require(t, visible, "expected runtime to be visible after grant")
	nodes, err := s.ListNodes(grantee.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(nodes) != 1 || nodes[0].ID != runtimeObj.ID), "expected granted tenant to see shared node, got %+v", nodes)
	if _, err := s.CreateApp(grantee.ID, project.ID, "after-share", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
	}); err != nil {
		t.Fatalf("create app on granted runtime: %v", err)
	}
	reservation, err := s.ReserveProjectRuntime(project.ID, runtimeObj.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(reservation.ProjectID != project.ID || reservation.RuntimeID != runtimeObj.ID), "unexpected runtime reservation: %+v", reservation)

	removed, err := s.RevokeRuntimeAccess(runtimeObj.ID, owner.ID, grantee.ID)
	mustNoErr(t, err)
	testkit.Require(t, removed, "expected runtime grant to be removed")
	visible, err = s.RuntimeVisibleToTenant(runtimeObj.ID, grantee.ID, false)
	mustNoErr(t, err)
	testkit.Require(t, !visible, "expected runtime to be hidden after revoke")
	nodes, err = s.ListNodes(grantee.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(nodes) == 0, "expected no shared nodes after revoke, got %+v", nodes)
	if _, err := s.CreateApp(grantee.ID, project.ID, "after-revoke", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after revoke, got %v", err)
	}
}

func TestRuntimePlatformSharedVisibleToAllTenants(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	owner := mustCreateTenant(t, s, "Platform Shared Owner")
	consumer := mustCreateTenant(t, s, "Platform Shared Consumer")
	project := mustCreateProject(t, s, consumer.ID, "shared-project", "")
	_, nodeSecret, err := s.CreateNodeKey(owner.ID, "default")
	mustNoErr(t, err)
	_, runtimeObj, err := s.BootstrapClusterNode(nodeSecret, "cluster-public", "https://cluster-public.example.com", nil, "", "")
	mustNoErr(t, err)

	runtimeObj, err = s.SetRuntimeAccessMode(runtimeObj.ID, owner.ID, model.RuntimeAccessModePlatformShared)
	mustNoErr(t, err)
	testkit.Requiref(t, runtimeObj.AccessMode == model.RuntimeAccessModePlatformShared, "expected platform-shared access mode, got %q", runtimeObj.AccessMode)

	visible, err := s.RuntimeVisibleToTenant(runtimeObj.ID, consumer.ID, false)
	mustNoErr(t, err)
	testkit.Require(t, visible, "expected platform-shared runtime to be visible")
	runtimes, err := s.ListRuntimes(consumer.ID, false)
	mustNoErr(t, err)
	found := false
	for _, candidate := range runtimes {
		if candidate.ID == runtimeObj.ID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected platform-shared runtime %s in visible runtime list", runtimeObj.ID)
	}
	nodes, err := s.ListNodes(consumer.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(nodes) != 1 || nodes[0].ID != runtimeObj.ID), "expected platform-shared node in visible node list, got %+v", nodes)
	if _, err := s.CreateApp(consumer.ID, project.ID, "platform-shared-app", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
	}); err != nil {
		t.Fatalf("create app on platform-shared runtime: %v", err)
	}
}

func TestSyncManagedSharedLocationRuntimesMaterializesSelectableTargets(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	if err := s.SyncManagedSharedLocationRuntimes([]map[string]string{
		{runtimepkg.LocationCountryCodeLabelKey: "HK"},
		{runtimepkg.LocationCountryCodeLabelKey: "JP"},
		{runtimepkg.LocationCountryCodeLabelKey: "hk"},
	}); err != nil {
		t.Fatalf("sync managed shared location runtimes: %v", err)
	}

	baseRuntime, err := s.GetRuntime(model.DefaultManagedRuntimeID)
	mustNoErr(t, err)
	if got := baseRuntime.Labels[runtimepkg.LocationCountryCodeLabelKey]; got != "" {
		t.Fatalf("expected base managed shared runtime to stay unconstrained, got country code %q", got)
	}

	hkRuntime, err := s.GetRuntime("runtime_managed_shared_loc_country-hk-56a83941")
	mustNoErr(t, err)
	testkit.Requiref(t, hkRuntime.Type == model.RuntimeTypeManagedShared, "expected hong kong runtime type %q, got %q", model.RuntimeTypeManagedShared, hkRuntime.Type)
	if got := hkRuntime.Labels[runtimepkg.LocationCountryCodeLabelKey]; got != "hk" {
		t.Fatalf("expected hong kong runtime country code %q, got %q", "hk", got)
	}

	jpRuntime, err := s.GetRuntime("runtime_managed_shared_loc_country-jp-a0543d60")
	mustNoErr(t, err)
	if got := jpRuntime.Labels[runtimepkg.LocationCountryCodeLabelKey]; got != "jp" {
		t.Fatalf("expected japan runtime country code %q, got %q", "jp", got)
	}
}

func TestSyncManagedSharedLocationRuntimesDeletesUnusedTargetsAndKeepsReferencedOnesOffline(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")

	if err := s.SyncManagedSharedLocationRuntimes([]map[string]string{
		{runtimepkg.LocationCountryCodeLabelKey: "HK"},
		{runtimepkg.LocationCountryCodeLabelKey: "JP"},
		{runtimepkg.LocationCountryCodeLabelKey: "US"},
	}); err != nil {
		t.Fatalf("initial sync managed shared location runtimes: %v", err)
	}

	const (
		hkRuntimeID = "runtime_managed_shared_loc_country-hk-56a83941"
		jpRuntimeID = "runtime_managed_shared_loc_country-jp-a0543d60"
		usRuntimeID = "runtime_managed_shared_loc_country-us-ee6bbcaf"
	)
	if _, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: jpRuntimeID,
	}); err != nil {
		t.Fatalf("create app on japan shared runtime: %v", err)
	}
	if err := s.EnsureManagedSharedLocationRuntime(map[string]string{
		runtimepkg.LocationCountryCodeLabelKey: "HK",
	}); err != nil {
		t.Fatalf("ensure one observed location: %v", err)
	}
	for _, runtimeID := range []string{jpRuntimeID, usRuntimeID} {
		runtimeObj, err := s.GetRuntime(runtimeID)
		if err != nil || runtimeObj.Status != model.RuntimeStatusActive {
			t.Fatalf("point observation changed unrelated location %s: status=%q err=%v", runtimeID, runtimeObj.Status, err)
		}
	}

	if err := s.SyncManagedSharedLocationRuntimes([]map[string]string{
		{runtimepkg.LocationCountryCodeLabelKey: "HK"},
	}); err != nil {
		t.Fatalf("resync managed shared location runtimes: %v", err)
	}

	if _, err := s.GetRuntime(hkRuntimeID); err != nil {
		t.Fatalf("expected hong kong runtime to remain active: %v", err)
	}
	if _, err := s.GetRuntime(usRuntimeID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected unreferenced united states runtime to be removed, got %v", err)
	}

	jpRuntime, err := s.GetRuntime(jpRuntimeID)
	mustNoErr(t, err)
	testkit.Requiref(t, jpRuntime.Status == model.RuntimeStatusOffline, "expected referenced japan runtime to become offline, got %q", jpRuntime.Status)
	if err := s.EnsureManagedSharedLocationRuntime(map[string]string{
		runtimepkg.LocationCountryCodeLabelKey: "JP",
	}); err != nil {
		t.Fatalf("restore observed location: %v", err)
	}
	for _, runtimeID := range []string{hkRuntimeID, jpRuntimeID} {
		runtimeObj, err := s.GetRuntime(runtimeID)
		if err != nil || runtimeObj.Status != model.RuntimeStatusActive {
			t.Fatalf("expected active location %s: status=%q err=%v", runtimeID, runtimeObj.Status, err)
		}
	}
}

func TestBootstrapNodePreservesOwnershipAcrossTenants(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	ownerA := mustCreateTenant(t, s, "Owner A")
	ownerB := mustCreateTenant(t, s, "Owner B")
	viewer := mustCreateTenant(t, s, "Viewer")
	keyA, secretA, err := s.CreateNodeKey(ownerA.ID, "default")
	mustNoErr(t, err)
	_, secretB, err := s.CreateNodeKey(ownerB.ID, "default")
	mustNoErr(t, err)

	_, runtimeA, runtimeKeyA, err := s.BootstrapNode(secretA, "worker", "https://owner-a.example.com", map[string]string{"zone": "a"}, "worker-a", "transfer-fingerprint")
	mustNoErr(t, err)
	testkit.Require(t, runtimeKeyA != "", "expected runtime key for owner A bootstrap")
	if _, err := s.GrantRuntimeAccess(runtimeA.ID, ownerA.ID, viewer.ID); err != nil {
		t.Fatalf("grant runtime access before transfer: %v", err)
	}

	visible, err := s.RuntimeVisibleToTenant(runtimeA.ID, viewer.ID, false)
	mustNoErr(t, err)
	testkit.Require(t, visible, "expected viewer to see granted runtime before transfer")

	_, _, _, err = s.BootstrapNode(secretB, "worker", "https://owner-b.example.com", map[string]string{"zone": "b"}, "worker-b", "transfer-fingerprint")
	testkit.Requiref(t, errors.Is(err, ErrConflict), "expected ownership conflict, got %v", err)
	preserved, err := s.GetRuntime(runtimeA.ID)
	testkit.Requiref(t, !(err != nil || preserved.TenantID != ownerA.ID || preserved.NodeKeyID != keyA.ID), "runtime ownership changed: %v", err)
	visible, err = s.RuntimeVisibleToTenant(runtimeA.ID, viewer.ID, false)
	testkit.Requiref(t, !(err != nil || !visible), "original sharing changed: %v", err)
}

func TestBootstrapClusterNodeNormalizesKubernetesNodeName(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Cluster Name Tenant")
	_, secret, err := s.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)

	_, runtimeObj, err := s.BootstrapClusterNode(
		secret,
		"VM-0-17-ubuntu-2",
		"https://cluster.example.com",
		nil,
		"VM-0-17-ubuntu",
		"cluster-name-fingerprint",
	)
	mustNoErr(t, err)

	testkit.Requiref(t, runtimeObj.Name == "vm-0-17-ubuntu-2", "expected normalized runtime name, got %q", runtimeObj.Name)
	testkit.Requiref(t, runtimeObj.ClusterNodeName == "vm-0-17-ubuntu-2", "expected normalized cluster node name, got %q", runtimeObj.ClusterNodeName)
	testkit.Requiref(t, runtimeObj.MachineName == "VM-0-17-ubuntu", "expected original machine name to be preserved, got %q", runtimeObj.MachineName)
}

func TestDeleteRuntimeRemovesOfflineOwnedRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Delete Runtime Tenant")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "orphaned-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	if _, err := s.DetachRuntimeOwnership(runtimeObj.ID); err != nil {
		t.Fatalf("detach runtime ownership: %v", err)
	}

	deletedRuntime, err := s.DeleteRuntime(runtimeObj.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, deletedRuntime.ID == runtimeObj.ID, "expected deleted runtime %q, got %q", runtimeObj.ID, deletedRuntime.ID)
	if _, err := s.GetRuntime(runtimeObj.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected runtime to be deleted, got %v", err)
	}
}

func TestDeleteRuntimeRejectsReferencedOfflineRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Delete Runtime Blocked Tenant")
	project := mustCreateProject(t, s, tenant.ID, "blocked-runtime", "blocked runtime project")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:   500,
		MemoryMebibytes: 1024,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "blocked-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	if _, err := s.CreateApp(tenant.ID, project.ID, "blocked-app", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
	}); err != nil {
		t.Fatalf("create app: %v", err)
	}
	if _, err := s.DetachRuntimeOwnership(runtimeObj.ID); err != nil {
		t.Fatalf("detach runtime ownership: %v", err)
	}

	_, err = s.DeleteRuntime(runtimeObj.ID)
	testkit.Requiref(t, errors.Is(err, ErrConflict), "expected conflict deleting referenced runtime, got %v", err)
	testkit.Requiref(t, strings.Contains(err.Error(), "apps, services, or active operations"), "expected delete blocker message, got %v", err)
}

func TestListAppsMetadataOmitsHydratedBackingServices(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "App Metadata Tenant")
	project := mustCreateProject(t, s, tenant.ID, "metadata", "")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:    2_000,
		MemoryMebibytes:  4_096,
		StorageGibibytes: 20,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}

	created, err := s.CreateApp(tenant.ID, project.ID, "metadata-app", "", model.AppSpec{
		Image:     "ghcr.io/example/metadata:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database:  "metadata",
			User:      "metadata",
			Password:  "secret",
			RuntimeID: "runtime_managed_shared",
		},
	})
	mustNoErr(t, err)

	fullApps, err := s.ListApps(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(fullApps) == 1, "expected one full app, got %+v", fullApps)
	if len(fullApps[0].BackingServices) != 1 {
		t.Fatalf("expected hydrated backing service in full view, got %+v", fullApps[0].BackingServices)
	}

	metadataApps, err := s.ListAppsMetadata(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(metadataApps) == 1, "expected one metadata app, got %+v", metadataApps)
	if metadataApps[0].ID != created.ID {
		t.Fatalf("expected metadata app %q, got %q", created.ID, metadataApps[0].ID)
	}
	if len(metadataApps[0].BackingServices) != 0 {
		t.Fatalf("expected metadata view to omit backing services, got %+v", metadataApps[0].BackingServices)
	}
	if metadataApps[0].Spec.Image != created.Spec.Image {
		t.Fatalf("expected metadata view to preserve spec image %q, got %q", created.Spec.Image, metadataApps[0].Spec.Image)
	}

	metadataByID, err := s.ListAppsMetadataByIDs([]string{"", created.ID, created.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, len(metadataByID) == 1, "expected one metadata app by id, got %+v", metadataByID)
	if metadataByID[0].ID != created.ID {
		t.Fatalf("expected metadata app by id %q, got %q", created.ID, metadataByID[0].ID)
	}
	if len(metadataByID[0].BackingServices) != 0 {
		t.Fatalf("expected metadata by id view to omit backing services, got %+v", metadataByID[0].BackingServices)
	}

	metadataByProject, err := s.ListAppsMetadataByProjectIDs([]string{"", project.ID, project.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, len(metadataByProject) == 1, "expected one metadata app by project, got %+v", metadataByProject)
	if metadataByProject[0].ID != created.ID {
		t.Fatalf("expected metadata app by project %q, got %q", created.ID, metadataByProject[0].ID)
	}
	if len(metadataByProject[0].BackingServices) != 0 {
		t.Fatalf("expected metadata by project view to omit backing services, got %+v", metadataByProject[0].BackingServices)
	}
}

func TestBootstrapClusterNodePreservesOwnershipAcrossTenants(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	ownerA := mustCreateTenant(t, s, "Cluster Owner A")
	ownerB := mustCreateTenant(t, s, "Cluster Owner B")
	viewer := mustCreateTenant(t, s, "Cluster Viewer")
	keyA, secretA, err := s.CreateNodeKey(ownerA.ID, "default")
	mustNoErr(t, err)
	_, secretB, err := s.CreateNodeKey(ownerB.ID, "default")
	mustNoErr(t, err)

	_, runtimeA, err := s.BootstrapClusterNode(secretA, "worker", "https://cluster-a.example.com", map[string]string{"zone": "a"}, "worker-a", "cluster-transfer-fingerprint")
	mustNoErr(t, err)
	if _, err := s.GrantRuntimeAccess(runtimeA.ID, ownerA.ID, viewer.ID); err != nil {
		t.Fatalf("grant cluster runtime access before transfer: %v", err)
	}
	if _, err := s.SetRuntimeAccessMode(runtimeA.ID, ownerA.ID, model.RuntimeAccessModePlatformShared); err != nil {
		t.Fatalf("set cluster runtime platform-shared before transfer: %v", err)
	}
	if _, err := s.SetRuntimePoolMode(runtimeA.ID, model.RuntimePoolModeInternalShared); err != nil {
		t.Fatalf("set cluster runtime shared-pool mode before transfer: %v", err)
	}

	visible, err := s.RuntimeVisibleToTenant(runtimeA.ID, viewer.ID, false)
	mustNoErr(t, err)
	testkit.Require(t, visible, "expected viewer to see cluster runtime before transfer")

	_, _, err = s.BootstrapClusterNode(secretB, "worker", "https://cluster-b.example.com", map[string]string{"zone": "b"}, "worker-b", "cluster-transfer-fingerprint")
	testkit.Requiref(t, errors.Is(err, ErrConflict), "expected ownership conflict, got %v", err)
	preserved, err := s.GetRuntime(runtimeA.ID)
	testkit.Requiref(t, !(err != nil || preserved.TenantID != ownerA.ID || preserved.NodeKeyID != keyA.ID), "runtime ownership changed: %v", err)
	visible, err = s.RuntimeVisibleToTenant(runtimeA.ID, viewer.ID, false)
	testkit.Requiref(t, !(err != nil || !visible), "original sharing changed: %v", err)
}

func TestSetRuntimePoolModeOnlyAllowsManagedOwnedRuntimes(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Pool Mode Tenant")
	_, clusterSecret, err := s.CreateNodeKey(tenant.ID, "cluster")
	mustNoErr(t, err)
	_, managedRuntime, err := s.BootstrapClusterNode(clusterSecret, "worker", "https://worker.example.com", nil, "", "")
	mustNoErr(t, err)

	updatedRuntime, err := s.SetRuntimePoolMode(managedRuntime.ID, model.RuntimePoolModeInternalShared)
	mustNoErr(t, err)
	testkit.Requiref(t, updatedRuntime.PoolMode == model.RuntimePoolModeInternalShared, "expected managed runtime pool mode %q, got %q", model.RuntimePoolModeInternalShared, updatedRuntime.PoolMode)
	machine, err := s.GetMachineByClusterNodeName(managedRuntime.ClusterNodeName)
	mustNoErr(t, err)
	testkit.Requiref(t, !machine.Policy.AllowBuilds, "pool membership must preserve saved build permission, got %#v", machine.Policy)
	testkit.Requiref(t, machine.Policy.AllowSharedPool, "expected shared-pool runtime machine workloads enabled, got %#v", machine.Policy)

	_, externalSecret, err := s.CreateNodeKey(tenant.ID, "external")
	mustNoErr(t, err)
	_, externalRuntime, _, err := s.BootstrapNode(externalSecret, "agent", "https://agent.example.com", nil, "", "")
	mustNoErr(t, err)
	if _, err := s.SetRuntimePoolMode(externalRuntime.ID, model.RuntimePoolModeInternalShared); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for external runtime pool mode, got %v", err)
	}
	if _, err := s.SetRuntimePoolMode("runtime_managed_shared", model.RuntimePoolModeInternalShared); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for built-in shared runtime pool mode, got %v", err)
	}
}

func TestDeleteTenantRemovesTenantOwnedResources(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Delete Me")
	otherTenant := mustCreateTenant(t, s, "Keep Me")

	project := mustCreateProject(t, s, tenant.ID, "web", "")
	if _, _, err := s.CreateAPIKey(tenant.ID, "tenant-admin", []string{"project.write"}); err != nil {
		t.Fatalf("create api key: %v", err)
	}
	token, enrollSecret, err := s.CreateEnrollmentToken(tenant.ID, "external", time.Hour)
	mustNoErr(t, err)
	testkit.Require(t, !(token.ID == "" || enrollSecret == ""), "expected enrollment token secret")
	if _, runtimeKey, err := s.ConsumeEnrollmentToken(enrollSecret, "external-1", "https://node2.example.com", map[string]string{"zone": "b"}, "", ""); err != nil {
		t.Fatalf("consume enrollment token: %v", err)
	} else if runtimeKey == "" {
		t.Fatal("expected runtime key")
	}

	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "cluster")
	mustNoErr(t, err)
	_, managedRuntime, err := s.BootstrapClusterNode(nodeSecret, "worker-1", "https://node1.example.com", map[string]string{"zone": "a"}, "", "")
	mustNoErr(t, err)

	app, err := s.CreateAppWithRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	desiredSpec := app.Spec
	if _, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &desiredSpec,
	}); err != nil {
		t.Fatalf("create operation: %v", err)
	}
	if err := s.AppendAuditEvent(model.AuditEvent{
		TenantID:   tenant.ID,
		ActorType:  model.ActorTypeBootstrap,
		ActorID:    "bootstrap",
		Action:     "tenant.test",
		TargetType: "tenant",
		TargetID:   tenant.ID,
	}); err != nil {
		t.Fatalf("append audit event: %v", err)
	}

	deletedTenant, err := s.DeleteTenant(tenant.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, deletedTenant.ID == tenant.ID, "expected deleted tenant id %s, got %s", tenant.ID, deletedTenant.ID)

	if _, err := s.GetTenant(tenant.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for deleted tenant, got %v", err)
	}

	tenants, err := s.ListTenants()
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(tenants) != 1 || tenants[0].ID != otherTenant.ID), "expected only other tenant to remain, got %+v", tenants)

	projects, err := s.ListProjects(tenant.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(projects) == 0, "expected no projects for deleted tenant, got %+v", projects)

	keys, err := s.ListAPIKeys(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(keys) == 0, "expected no api keys for deleted tenant, got %+v", keys)

	tokens, err := s.ListEnrollmentTokens(tenant.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(tokens) == 0, "expected no enrollment tokens for deleted tenant, got %+v", tokens)

	nodeKeys, err := s.ListNodeKeys(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(nodeKeys) == 0, "expected no node keys for deleted tenant, got %+v", nodeKeys)

	nodes, err := s.ListNodes(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(nodes) == 0, "expected no nodes for deleted tenant, got %+v", nodes)

	apps, err := s.ListApps(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(apps) == 0, "expected no apps for deleted tenant, got %+v", apps)

	ops, err := s.ListOperations(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 0, "expected no operations for deleted tenant, got %+v", ops)

	events, err := s.ListAuditEvents("", true, 0)
	mustNoErr(t, err)
	testkit.Requiref(t, len(events) == 0, "expected tenant audit events to be deleted, got %+v", events)

	runtimes, err := s.ListRuntimes("", true)
	mustNoErr(t, err)
	foundShared := false
	for _, runtime := range runtimes {
		if runtime.ID == "runtime_managed_shared" {
			foundShared = true
		}
		testkit.Requiref(t, runtime.ID != managedRuntime.ID, "expected tenant managed runtime %s to be deleted", managedRuntime.ID)
	}
	testkit.Require(t, foundShared, "expected runtime_managed_shared to remain after deleting tenant")
}

func TestCreateImportedAppRejectsDuplicateHostname(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Imported Apps")
	project := mustCreateProject(t, s, tenant.ID, "web", "")

	spec := model.AppSpec{
		Image:     "127.0.0.1:30500/fugue-apps/demo:latest",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}
	source := model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
	}
	route := model.AppRoute{
		Hostname:    "demo.app.example.com",
		BaseDomain:  "app.example.com",
		PublicURL:   "https://demo.app.example.com",
		ServicePort: 80,
	}

	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", spec, source, route)
	mustNoErr(t, err)
	if app.Route == nil || app.Route.Hostname != route.Hostname {
		t.Fatalf("expected route hostname %s, got %+v", route.Hostname, app.Route)
	}

	_, err = s.CreateImportedApp(tenant.ID, project.ID, "demo-2", "", spec, source, route)
	testkit.Requiref(t, errors.Is(err, ErrConflict), "expected ErrConflict for duplicate hostname, got %v", err)

	found, err := s.GetAppByHostname(route.Hostname)
	mustNoErr(t, err)
	testkit.Requiref(t, found.ID == app.ID, "expected app id %s, got %s", app.ID, found.ID)
}

func TestUpdateAppRouteReleasesPreviousHostname(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Route Updates")
	project := mustCreateProject(t, s, tenant.ID, "web", "")

	app, err := s.CreateAppWithRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "127.0.0.1:30500/fugue-apps/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    "demo.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://demo.apps.example.com",
		ServicePort: 8080,
	})
	mustNoErr(t, err)

	updated, err := s.UpdateAppRoute(app.ID, model.AppRoute{
		Hostname:   "fresh.apps.example.com",
		BaseDomain: "apps.example.com",
		PublicURL:  "https://fresh.apps.example.com",
	})
	mustNoErr(t, err)
	if updated.Route == nil || updated.Route.Hostname != "fresh.apps.example.com" {
		t.Fatalf("expected updated hostname fresh.apps.example.com, got %+v", updated.Route)
	}
	testkit.Requiref(t, updated.Route.ServicePort == 8080, "expected service port 8080 to be preserved, got %d", updated.Route.ServicePort)

	found, err := s.GetAppByHostname("fresh.apps.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, found.ID == app.ID, "expected updated hostname to resolve to app %s, got %s", app.ID, found.ID)
	if _, err := s.GetAppByHostname("demo.apps.example.com"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected old hostname to be released, got %v", err)
	}
}

func TestUpdateAppRouteRejectsDuplicateHostname(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Route Conflicts")
	project := mustCreateProject(t, s, tenant.ID, "web", "")

	spec := model.AppSpec{
		Image:     "127.0.0.1:30500/fugue-apps/demo:latest",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}
	app, err := s.CreateAppWithRoute(tenant.ID, project.ID, "demo", "", spec, model.AppRoute{
		Hostname:    "demo.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://demo.apps.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)
	_, err = s.CreateAppWithRoute(tenant.ID, project.ID, "taken", "", spec, model.AppRoute{
		Hostname:    "taken.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://taken.apps.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	_, err = s.UpdateAppRoute(app.ID, model.AppRoute{
		Hostname:   "taken.apps.example.com",
		BaseDomain: "apps.example.com",
		PublicURL:  "https://taken.apps.example.com",
	})
	testkit.Requiref(t, errors.Is(err, ErrConflict), "expected ErrConflict for duplicate hostname update, got %v", err)
}

func TestCreateImportedAppAllowsPendingImportPlaceholder(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Pending Import")
	project := mustCreateProject(t, s, tenant.ID, "web", "")

	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyAuto,
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, app.Status.Phase == "importing", "expected importing phase, got %q", app.Status.Phase)
	testkit.Requiref(t, app.Spec.Image == "", "expected empty image placeholder, got %q", app.Spec.Image)
}

func TestDeployOperationUpdatesImportedAppSource(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Rebuild")
	project := mustCreateProject(t, s, tenant.ID, "web", "")

	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "127.0.0.1:30500/fugue-apps/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		SourceDir:     "",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "oldcommit",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	spec := app.Spec
	spec.Image = "127.0.0.1:30500/fugue-apps/demo:git-new"
	source := model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		SourceDir:     "dist",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "newcommit",
	}

	op, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &spec,
		DesiredSource: &source,
	})
	mustNoErr(t, err)

	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim operation: %v", err)
	} else if !found {
		t.Fatal("expected pending operation")
	}

	if _, err := s.CompleteManagedOperation(op.ID, "/tmp/demo.yaml", "rebuilt"); err != nil {
		t.Fatalf("complete managed operation: %v", err)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Spec.Image == spec.Image, "expected image %s, got %s", spec.Image, app.Spec.Image)
	testkit.Require(t, app.Source != nil, "expected source to be preserved")
	testkit.Requiref(t, app.Source.CommitSHA == source.CommitSHA, "expected commit %s, got %s", source.CommitSHA, app.Source.CommitSHA)
	testkit.Requiref(t, app.Source.SourceDir == source.SourceDir, "expected source dir %s, got %s", source.SourceDir, app.Source.SourceDir)
}

func TestImportOperationClaimsAsManagedEvenForExternalRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "External Import")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	token, secret, err := s.CreateEnrollmentToken(tenant.ID, "worker", time.Hour)
	mustNoErr(t, err)
	testkit.Require(t, token.ID != "", "expected enrollment token id")
	externalRuntime, _, err := s.ConsumeEnrollmentToken(secret, "tenant-vps-1", "https://vps.example.com", nil, "", "")
	mustNoErr(t, err)

	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "",
		Ports:     []int{3000},
		Replicas:  1,
		RuntimeID: externalRuntime.ID,
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyDockerfile,
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 3000,
	})
	mustNoErr(t, err)

	spec := app.Spec
	source := *app.Source
	op, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeImport,
		AppID:         app.ID,
		DesiredSpec:   &spec,
		DesiredSource: &source,
	})
	mustNoErr(t, err)

	claimed, found, err := s.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected claimed import operation")
	testkit.Requiref(t, claimed.ID == op.ID, "expected claimed id %s, got %s", op.ID, claimed.ID)
	testkit.Requiref(t, !(claimed.ExecutionMode != model.ExecutionModeManaged || claimed.Status != model.OperationStatusRunning), "expected managed running import, got mode=%s status=%s", claimed.ExecutionMode, claimed.Status)
	testkit.Requiref(t, claimed.AssignedRuntimeID == "", "expected import to stay unassigned, got %q", claimed.AssignedRuntimeID)
}

func TestDeployOperationUpdatesRouteServicePort(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Route Port")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyDockerfile,
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	spec := app.Spec
	spec.Image = "registry.example.com/demo:new"
	spec.Ports = []int{3000}
	op, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &spec,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected deploy operation")
	}
	if _, err := s.CompleteManagedOperation(op.ID, "/tmp/demo.yaml", "deployed"); err != nil {
		t.Fatalf("complete deploy operation: %v", err)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Require(t, app.Route != nil, "expected route to remain present")
	testkit.Requiref(t, app.Route.ServicePort == 3000, "expected route service port 3000, got %d", app.Route.ServicePort)
}

func TestDeployOperationClearsRouteForBackgroundApps(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Background Route")
	project := mustCreateProject(t, s, tenant.ID, "workers", "")
	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyDockerfile,
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	spec := app.Spec
	spec.Image = "registry.example.com/demo:new"
	spec.NetworkMode = model.AppNetworkModeBackground
	spec.Ports = nil
	op, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &spec,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected deploy operation")
	}
	if _, err := s.CompleteManagedOperation(op.ID, "/tmp/demo.yaml", "deployed"); err != nil {
		t.Fatalf("complete deploy operation: %v", err)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	if app.Route != nil {
		t.Fatalf("expected background deploy to clear route, got %+v", app.Route)
	}
}

func TestFailedOperationMarksAppFailed(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Failed Operation")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyAuto,
	}, model.AppRoute{
		Hostname:   "demo.example.com",
		BaseDomain: "example.com",
		PublicURL:  "https://demo.example.com",
	})
	mustNoErr(t, err)

	spec := app.Spec
	source := *app.Source
	op, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeImport,
		AppID:         app.ID,
		DesiredSpec:   &spec,
		DesiredSource: &source,
	})
	mustNoErr(t, err)

	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim operation: %v", err)
	} else if !found {
		t.Fatal("expected operation to be claimed")
	}

	if _, err := s.FailOperation(op.ID, "git clone failed"); err != nil {
		t.Fatalf("fail operation: %v", err)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Status.Phase == "failed", "expected app phase failed, got %q", app.Status.Phase)
	testkit.Requiref(t, app.Status.LastOperationID == op.ID, "expected last operation %s, got %s", op.ID, app.Status.LastOperationID)
	testkit.Requiref(t, app.Status.LastMessage == "git clone failed", "expected last message to be propagated, got %q", app.Status.LastMessage)
}

func TestUpdateOperationProgressRefreshesRunningOperationAndApp(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Progress Test")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:old",
		Ports:     []int{3000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyDockerfile,
	}, model.AppRoute{})
	mustNoErr(t, err)

	spec := app.Spec
	source := *app.Source
	op, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeImport,
		AppID:         app.ID,
		DesiredSpec:   &spec,
		DesiredSource: &source,
	})
	mustNoErr(t, err)
	claimed, found, err := s.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected operation to be claimed")

	progressMessage := "import still running (2m); waiting for source build or image push"
	progress, err := s.UpdateOperationProgress(op.ID, progressMessage)
	mustNoErr(t, err)
	testkit.Requiref(t, progress.UpdatedAt.After(claimed.UpdatedAt), "expected progress update to advance updated_at, claimed=%s progress=%s", claimed.UpdatedAt, progress.UpdatedAt)
	testkit.Requiref(t, progress.ResultMessage == progressMessage, "unexpected progress message %q", progress.ResultMessage)

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Status.LastMessage == progressMessage, "expected app last message to track progress, got %q", app.Status.LastMessage)
	testkit.Requiref(t, app.Status.Phase == "importing", "expected app phase importing, got %q", app.Status.Phase)

	if _, err := s.CompleteManagedOperation(op.ID, "", "done"); err != nil {
		t.Fatalf("complete operation: %v", err)
	}
	if _, err := s.UpdateOperationProgress(op.ID, "late progress"); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict after completion, got %v", err)
	}
}

func TestFailedRebuildKeepsDeployedPhaseWhenLiveVersionExists(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Failed Rebuild")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:old",
		Ports:     []int{3000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyDockerfile,
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 3000,
	})
	mustNoErr(t, err)

	deploySpec := app.Spec
	deploySource := *app.Source
	deployOp, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &deploySpec,
		DesiredSource: &deploySource,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected deploy operation")
	}
	if _, err := s.CompleteManagedOperation(deployOp.ID, "/tmp/demo.yaml", "deployed"); err != nil {
		t.Fatalf("complete deploy operation: %v", err)
	}

	rebuildSpec := app.Spec
	rebuildSource := *app.Source
	rebuildOp, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeImport,
		AppID:         app.ID,
		DesiredSpec:   &rebuildSpec,
		DesiredSource: &rebuildSource,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim rebuild import operation: %v", err)
	} else if !found {
		t.Fatal("expected rebuild import operation")
	}
	if _, err := s.FailOperation(rebuildOp.ID, "kaniko failed"); err != nil {
		t.Fatalf("fail rebuild import operation: %v", err)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Status.Phase == "unknown", "expected unknown phase until fresh runtime evidence, got %q", app.Status.Phase)
	testkit.Requiref(t, app.Status.LastOperationID == rebuildOp.ID, "expected last operation %s, got %s", rebuildOp.ID, app.Status.LastOperationID)
	testkit.Requiref(t, app.Status.LastMessage == "kaniko failed", "expected last message to contain rebuild failure, got %q", app.Status.LastMessage)
	testkit.Requiref(t, app.Status.CurrentRuntimeID == "runtime_managed_shared", "expected current runtime to stay managed-shared, got %q", app.Status.CurrentRuntimeID)
	testkit.Requiref(t, app.Status.CurrentReplicas == 1, "expected current replicas to stay 1, got %d", app.Status.CurrentReplicas)
}

func TestSyncObservedManagedAppBaselineUpdatesSpecAndSource(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Observed Baseline")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.pull.example/fugue-apps/demo:git-old",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyDockerfile,
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 8080,
	})
	mustNoErr(t, err)

	desiredSpec := app.Spec
	desiredSpec.Image = "registry.pull.example/fugue-apps/demo:git-newcommit"
	desiredSpec.Env = map[string]string{
		"APP_ENV":          "prod",
		"FUGUE_PROJECT_ID": project.ID,
		"FUGUE_TOKEN":      "runtime-token",
		"FUGUE_ONLY":       "user-defined",
	}
	desiredSource := *app.Source
	desiredSource.CommitSHA = "newcommit"
	desiredSource.ResolvedImageRef = "registry.push.example/fugue-apps/demo:git-newcommit"

	updated, err := s.SyncObservedManagedAppBaseline(app.ID, desiredSpec, &desiredSource)
	mustNoErr(t, err)
	if got := updated.Spec.Image; got != desiredSpec.Image {
		t.Fatalf("expected updated spec image %q, got %q", desiredSpec.Image, got)
	}
	testkit.Require(t, updated.Source != nil, "expected updated source")
	if got := updated.Source.CommitSHA; got != "newcommit" {
		t.Fatalf("expected updated source commit newcommit, got %q", got)
	}
	if got := updated.Source.ResolvedImageRef; got != desiredSource.ResolvedImageRef {
		t.Fatalf("expected updated resolved image ref %q, got %q", desiredSource.ResolvedImageRef, got)
	}
	if got := updated.Spec.Env["APP_ENV"]; got != "prod" {
		t.Fatalf("expected APP_ENV to be synced, got %q", got)
	}
	if got := updated.Spec.Env["FUGUE_ONLY"]; got != "user-defined" {
		t.Fatalf("expected non-injected FUGUE_ONLY to be synced, got %q", got)
	}
	for _, key := range []string{"FUGUE_PROJECT_ID", "FUGUE_TOKEN"} {
		if got := updated.Spec.Env[key]; got != "" {
			t.Fatalf("expected injected env %s to be stripped from synced baseline, got %q", key, got)
		}
	}
}

func TestCreateOperationStripsInjectedFugueEnvFromDesiredSpec(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Operation Env")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)

	desiredSpec := app.Spec
	desiredSpec.Env = map[string]string{
		"APP_ENV":      "prod",
		"FUGUE_APP_ID": app.ID,
		"FUGUE_TOKEN":  "runtime-token",
		"FUGUE_ONLY":   "user-defined",
	}
	op, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &desiredSpec,
	})
	mustNoErr(t, err)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec")
	if got := op.DesiredSpec.Env["APP_ENV"]; got != "prod" {
		t.Fatalf("expected APP_ENV in operation desired spec, got %q", got)
	}
	if got := op.DesiredSpec.Env["FUGUE_ONLY"]; got != "user-defined" {
		t.Fatalf("expected FUGUE_ONLY in operation desired spec, got %q", got)
	}
	for _, key := range []string{"FUGUE_APP_ID", "FUGUE_TOKEN"} {
		if got := op.DesiredSpec.Env[key]; got != "" {
			t.Fatalf("expected injected env %s to be stripped from operation desired spec, got %q", key, got)
		}
	}
}

func TestCreateOperationImmediatelyRefreshesFailedAppStatus(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Immediate Refresh")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	importSpec := app.Spec
	importSource := *app.Source
	failedOp, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeImport,
		AppID:         app.ID,
		DesiredSpec:   &importSpec,
		DesiredSource: &importSource,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim failed import operation: %v", err)
	} else if !found {
		t.Fatal("expected failed import operation")
	}
	if _, err := s.FailOperation(failedOp.ID, "old build failed"); err != nil {
		t.Fatalf("fail old operation: %v", err)
	}

	deploySpec := app.Spec
	deploySpec.Image = "registry.example.com/demo:new"
	deployOp, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &deploySpec,
	})
	mustNoErr(t, err)

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Status.Phase == "deploying", "expected phase deploying after create, got %q", app.Status.Phase)
	testkit.Requiref(t, app.Status.LastOperationID == deployOp.ID, "expected last operation %s, got %s", deployOp.ID, app.Status.LastOperationID)
	testkit.Requiref(t, app.Status.LastMessage == "deploy queued", "expected deploy queued message, got %q", app.Status.LastMessage)
}

func TestFailedOperationIsExposedAsHistoryWithoutServingAsRuntimeEvidence(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Failure history")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example/demo:old",
		Replicas:  1,
		RuntimeID: model.DefaultManagedRuntimeID,
	})
	mustNoErr(t, err)
	desired := app.Spec
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &desired})
	mustNoErr(t, err)
	if _, _, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim operation: %v", err)
	}
	beforeFailure, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	failed, err := s.FailOperation(op.ID, "image missing")
	mustNoErr(t, err)
	testkit.Requiref(t, !(failed.Status != model.OperationStatusFailed || failed.ResultMessage != "image missing" || failed.CompletedAt == nil), "failure must replace in-progress message and set terminal state: %+v", failed)
	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	if app.Status.LastFailedOperation == nil || app.Status.LastFailedOperation.ID != failed.ID || app.Status.LastFailedOperation.ErrorMessage != "image missing" {
		t.Fatalf("expected redacted last failure summary, got %#v", app.Status.LastFailedOperation)
	}
	testkit.Requiref(t, app.Status.CurrentReplicas == beforeFailure.Status.CurrentReplicas, "failure history must not rewrite stored replica count: before=%d after=%d", beforeFailure.Status.CurrentReplicas, app.Status.CurrentReplicas)
	if app.ObservedStatus != nil {
		t.Fatalf("store must not synthesize runtime evidence from a failed operation: %#v", app.ObservedStatus)
	}

	// Re-open/repair proves the history is also backfilled for pre-existing
	// failed operations rather than depending on the failure transition hook.
	mustNoErr(t, s.Init())
	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	if app.Status.LastFailedOperation == nil || app.Status.LastFailedOperation.ID != failed.ID {
		t.Fatalf("expected failed operation history after repair, got %#v", app.Status.LastFailedOperation)
	}
}

func TestClaimAndRequeueManagedOperationRefreshAppStatus(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Claim Refresh")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:   500,
		MemoryMebibytes: 1024,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}

	replicas := 2
	op, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeScale,
		AppID:           app.ID,
		DesiredReplicas: &replicas,
	})
	mustNoErr(t, err)

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(app.Status.Phase != "scaling" || app.Status.LastMessage != "scale queued"), "expected scaling/scale queued after create, got phase=%q message=%q", app.Status.Phase, app.Status.LastMessage)

	claimed, found, err := s.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected claimed scale operation")
	testkit.Requiref(t, claimed.ID == op.ID, "expected claimed id %s, got %s", op.ID, claimed.ID)

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(app.Status.Phase != "scaling" || app.Status.LastMessage != "scale in progress"), "expected scaling/scale in progress after claim, got phase=%q message=%q", app.Status.Phase, app.Status.LastMessage)

	requeued, err := s.RequeueManagedOperation(op.ID, "operation requeued after controller restart")
	mustNoErr(t, err)
	testkit.Requiref(t, requeued.Status == model.OperationStatusPending, "expected requeued status pending, got %q", requeued.Status)
	if requeued.StartedAt != nil || requeued.CompletedAt != nil {
		t.Fatalf("expected cleared timestamps after requeue, got started=%v completed=%v", requeued.StartedAt, requeued.CompletedAt)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Status.Phase == "scaling", "expected phase scaling after requeue, got %q", app.Status.Phase)
	testkit.Requiref(t, app.Status.LastOperationID == op.ID, "expected last operation %s after requeue, got %s", op.ID, app.Status.LastOperationID)
	testkit.Requiref(t, app.Status.LastMessage == "operation requeued after controller restart", "expected requeue message, got %q", app.Status.LastMessage)
}

func TestScaleOperationAllowsZeroAndDisablesApp(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Disable App")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)

	replicas := 0
	op, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeScale,
		AppID:           app.ID,
		DesiredReplicas: &replicas,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim operation: %v", err)
	} else if !found {
		t.Fatal("expected pending operation")
	}
	if _, err := s.CompleteManagedOperation(op.ID, "/tmp/demo-disabled.yaml", "disabled"); err != nil {
		t.Fatalf("complete operation: %v", err)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(app.Spec.Replicas != 0 || app.Status.CurrentReplicas != 0), "expected replicas=0 after disable, got spec=%d status=%d", app.Spec.Replicas, app.Status.CurrentReplicas)
	testkit.Requiref(t, app.Status.Phase == "disabled", "expected phase disabled, got %s", app.Status.Phase)
}

func TestDeleteOperationTombstonesAppAndFreesNameAndHostname(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Delete App")
	project := mustCreateProject(t, s, tenant.ID, "web", "")

	spec := model.AppSpec{
		Image:     "registry.example.com/demo:latest",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}
	source := model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
	}
	route := model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	}

	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", spec, source, route)
	mustNoErr(t, err)

	op, err := s.CreateOperation(model.Operation{
		TenantID: tenant.ID,
		Type:     model.OperationTypeDelete,
		AppID:    app.ID,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim delete operation: %v", err)
	} else if !found {
		t.Fatal("expected pending delete operation")
	}
	if _, err := s.CompleteManagedOperation(op.ID, "/tmp/demo-delete.yaml", "deleted"); err != nil {
		t.Fatalf("complete delete operation: %v", err)
	}

	if _, err := s.GetApp(app.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted app to be hidden, got %v", err)
	}
	if _, err := s.GetAppByHostname(route.Hostname); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted app hostname to be released, got %v", err)
	}

	apps, err := s.ListApps(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(apps) == 0, "expected no visible apps after delete, got %+v", apps)

	recreated, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", spec, source, route)
	mustNoErr(t, err)
	testkit.Requiref(t, recreated.ID != app.ID, "expected recreated app to have a new id, got %s", recreated.ID)
}

func TestIdempotencyRecordLifecycle(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Idempotency")

	project := mustCreateProject(t, s, tenant.ID, "example", "")
	app, err := s.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "example", "", model.AppSpec{Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/source"})
	mustNoErr(t, err)

	record, fresh, err := s.ReserveIdempotencyRecord(model.IdempotencyScopeAppImportGitHub, tenant.ID, "key-1", "hash-a")
	mustNoErr(t, err)
	testkit.Requiref(t, !(!fresh || record.Status != model.IdempotencyStatusPending), "expected fresh pending reservation, got fresh=%v record=%+v", fresh, record)

	record, fresh, err = s.ReserveIdempotencyRecord(model.IdempotencyScopeAppImportGitHub, tenant.ID, "key-1", "hash-a")
	mustNoErr(t, err)
	testkit.Requiref(t, !fresh, "expected existing reservation, got fresh=%v", fresh)

	if _, _, err := s.ReserveIdempotencyRecord(model.IdempotencyScopeAppImportGitHub, tenant.ID, "key-1", "hash-b"); !errors.Is(err, ErrIdempotencyMismatch) {
		t.Fatalf("expected ErrIdempotencyMismatch, got %v", err)
	}

	record, err = s.CompleteIdempotencyRecord(model.IdempotencyScopeAppImportGitHub, tenant.ID, "key-1", app.ID, "op_demo")
	mustNoErr(t, err)
	testkit.Requiref(t, !(record.Status != model.IdempotencyStatusCompleted || record.AppID != app.ID || record.OperationID != "op_demo"), "unexpected completed idempotency record: %+v", record)

	record, fresh, err = s.ReserveIdempotencyRecord(model.IdempotencyScopeAppImportGitHub, tenant.ID, "key-1", "hash-a")
	mustNoErr(t, err)
	testkit.Requiref(t, !(fresh || record.Status != model.IdempotencyStatusCompleted), "expected completed record replay, got fresh=%v record=%+v", fresh, record)

	if _, fresh, err := s.ReserveIdempotencyRecord(model.IdempotencyScopeAppImportGitHub, tenant.ID, "key-2", "hash-z"); err != nil {
		t.Fatalf("reserve second key: %v", err)
	} else if !fresh {
		t.Fatal("expected fresh second key")
	}
	mustNoErr(t, s.ReleaseIdempotencyRecord(model.IdempotencyScopeAppImportGitHub, tenant.ID, "key-2"))
	if _, fresh, err := s.ReserveIdempotencyRecord(model.IdempotencyScopeAppImportGitHub, tenant.ID, "key-2", "hash-z"); err != nil {
		t.Fatalf("reserve released idempotency record: %v", err)
	} else if !fresh {
		t.Fatal("expected released key to be reservable again")
	}
}

func TestDeleteProjectConflictsUntilAppDeleted(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Project Delete Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	appResources := model.DefaultManagedAppResources()
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		Resources: &appResources,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)

	const recreateKey = "example-recreate"
	if _, _, err := s.ReserveIdempotencyRecord(model.IdempotencyScopeAppImportGitHub, tenant.ID, recreateKey, "request-hash"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CompleteIdempotencyRecord(model.IdempotencyScopeAppImportGitHub, tenant.ID, recreateKey, app.ID, "operation-import"); err != nil {
		t.Fatal(err)
	}

	if _, err := s.DeleteProject(project.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict while app exists, got %v", err)
	}

	deleteOp, err := s.CreateOperation(model.Operation{
		TenantID: tenant.ID,
		Type:     model.OperationTypeDelete,
		AppID:    app.ID,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim delete operation: %v", err)
	} else if !found {
		t.Fatal("expected pending delete operation")
	}
	if _, err := s.CompleteManagedOperation(deleteOp.ID, "/tmp/demo-delete.yaml", "deleted"); err != nil {
		t.Fatalf("complete delete operation: %v", err)
	}

	deletedProject, err := s.DeleteProject(project.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, deletedProject.ID == project.ID, "expected deleted project id %s, got %s", project.ID, deletedProject.ID)

	projects, err := s.ListProjects(tenant.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(projects) == 0, "expected project to be removed, got %+v", projects)
	if _, fresh, err := s.ReserveIdempotencyRecord(model.IdempotencyScopeAppImportGitHub, tenant.ID, recreateKey, "request-hash"); err != nil || !fresh {
		t.Fatalf("deleted project's import result blocks recreation: fresh=%v err=%v", fresh, err)
	}

}

func TestRequestedProjectDeleteFinalizesAfterLastAppDelete(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Project Delete Request Tenant")
	project := mustCreateProject(t, s, tenant.ID, "stack", "")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:    2000,
		MemoryMebibytes:  4096,
		StorageGibibytes: 30,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}

	appResources := model.DefaultManagedAppResources()
	app, err := s.CreateApp(tenant.ID, project.ID, "api", "", model.AppSpec{
		Image:     "ghcr.io/example/api:latest",
		Ports:     []int{8080},
		Replicas:  1,
		Resources: &appResources,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	service, err := s.CreateBackingService(tenant.ID, project.ID, "main-db", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			Password: "secret",
			User:     "demo",
		},
	})
	mustNoErr(t, err)
	if _, err := s.BindBackingService(tenant.ID, app.ID, service.ID, "", nil); err != nil {
		t.Fatalf("bind backing service: %v", err)
	}

	if _, alreadyRequested, err := s.MarkProjectDeleteRequested(project.ID); err != nil {
		t.Fatalf("mark project delete requested: %v", err)
	} else if alreadyRequested {
		t.Fatal("expected first project delete request to be new")
	}

	if _, err := s.CreateApp(tenant.ID, project.ID, "worker", "", model.AppSpec{
		Image:     "ghcr.io/example/worker:latest",
		Ports:     []int{8081},
		Replicas:  1,
		Resources: &appResources,
		RuntimeID: "runtime_managed_shared",
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict when creating app in deleting project, got %v", err)
	}

	if _, err := s.CreateBackingService(tenant.ID, project.ID, "cache", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{
			Database: "cache",
			Password: "secret",
			User:     "cache",
		},
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict when creating backing service in deleting project, got %v", err)
	}

	deleteOp, err := s.CreateOperation(model.Operation{
		TenantID: tenant.ID,
		Type:     model.OperationTypeDelete,
		AppID:    app.ID,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim delete operation: %v", err)
	} else if !found {
		t.Fatal("expected pending delete operation")
	}
	if _, err := s.CompleteManagedOperation(deleteOp.ID, "/tmp/api-delete.yaml", "deleted"); err != nil {
		t.Fatalf("complete delete operation: %v", err)
	}

	if _, err := s.GetProject(project.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected project to be deleted after last app delete, got %v", err)
	}
	if _, err := s.GetBackingService(service.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected backing service to be deleted after project cleanup, got %v", err)
	}
	events, err := s.ListAuditEvents(tenant.ID, false, 0)
	mustNoErr(t, err)
	testkit.Requiref(t, len(events) == 1, "expected one finalizer audit event, got %+v", events)
	if events[0].Action != "project.delete" {
		t.Fatalf("expected project.delete audit event, got %q", events[0].Action)
	}
	if events[0].ActorType != model.ActorTypeSystem {
		t.Fatalf("expected system actor type, got %q", events[0].ActorType)
	}
	if events[0].ActorID != "project-delete-finalizer" {
		t.Fatalf("expected project delete finalizer actor id, got %q", events[0].ActorID)
	}
	if events[0].TargetID != project.ID {
		t.Fatalf("expected deleted project target %q, got %q", project.ID, events[0].TargetID)
	}
	if got := events[0].Metadata["finalized_from_request"]; got != "true" {
		t.Fatalf("expected finalized_from_request metadata, got %+v", events[0].Metadata)
	}
}

func TestDeletedAppRemainsHiddenAfterLaterFailedDeploy(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Delete Tombstone Tenant")
	project := mustCreateProject(t, s, tenant.ID, "web", "")

	spec := model.AppSpec{
		Image:     "registry.example.com/demo:latest",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}
	source := model.AppSource{
		Type:            model.AppSourceTypeGitHubPublic,
		RepoURL:         "https://github.com/example/demo",
		RepoBranch:      "main",
		BuildStrategy:   model.AppBuildStrategyStaticSite,
		CommitSHA:       "oldcommit",
		ComposeService:  "gateway",
		ImageNameSuffix: "gateway",
	}
	route := model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	}

	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", spec, source, route)
	mustNoErr(t, err)

	deleteOp, err := s.CreateOperation(model.Operation{
		TenantID: tenant.ID,
		Type:     model.OperationTypeDelete,
		AppID:    app.ID,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim delete operation: %v", err)
	} else if !found {
		t.Fatal("expected pending delete operation")
	}
	if _, err := s.CompleteManagedOperation(deleteOp.ID, "/tmp/demo-delete.yaml", "deleted"); err != nil {
		t.Fatalf("complete delete operation: %v", err)
	}

	deploySpec := spec
	deploySpec.Image = "registry.example.com/demo:git-next"
	deploySource := source
	deploySource.CommitSHA = "newcommit"
	failedDeploy, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &deploySpec,
		DesiredSource: &deploySource,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim failed deploy: %v", err)
	} else if !found {
		t.Fatal("expected failed deploy on tombstone")
	}
	if _, err := s.FailOperation(failedDeploy.ID, "registry missing"); err != nil {
		t.Fatalf("fail deploy on tombstone: %v", err)
	}

	if _, err := s.GetApp(app.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted tombstone to stay hidden, got %v", err)
	}

	apps, err := s.ListAppsMetadataByProjectIDs([]string{project.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, len(apps) == 0, "expected deleted tombstone to be excluded from project app metadata, got %+v", apps)

	if _, err := s.DeleteProject(project.ID); err != nil {
		t.Fatalf("delete project after tombstone deploy failure: %v", err)
	}
}

func TestPurgeAppRemovesImportedPlaceholderResources(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Purge Import Tenant")
	project := mustCreateProject(t, s, tenant.ID, "imports", "")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:    750,
		MemoryMebibytes:  1536,
		StorageGibibytes: 30,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}
	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		BuildStrategy: model.AppBuildStrategyBuildpacks,
	}, model.AppRoute{})
	mustNoErr(t, err)
	specCopy := cloneAppSpec(&app.Spec)
	sourceCopy := cloneAppSource(app.Source)
	if _, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeImport,
		AppID:         app.ID,
		DesiredSpec:   specCopy,
		DesiredSource: sourceCopy,
	}); err != nil {
		t.Fatalf("create import operation: %v", err)
	}

	purgedApp, err := s.PurgeApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, purgedApp.ID == app.ID, "expected purged app id %s, got %s", app.ID, purgedApp.ID)

	if _, err := s.GetApp(app.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected app to be removed, got %v", err)
	}
	services, err := s.ListBackingServices(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(services) == 0, "expected owned backing services to be removed, got %+v", services)
	ops, err := s.ListOperations(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 0, "expected operations to be removed with purged app, got %+v", ops)
}

func TestListOperationsWithDesiredSourceByApps(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Image Usage Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	firstApp, err := s.CreateApp(tenant.ID, project.ID, "first", "", model.AppSpec{
		Image:     "registry.example.com/first:old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	secondApp, err := s.CreateApp(tenant.ID, project.ID, "second", "", model.AppSpec{
		Image:     "registry.example.com/second:old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	thirdApp, err := s.CreateApp(tenant.ID, project.ID, "third", "", model.AppSpec{
		Image:     "registry.example.com/third:old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)

	firstSource := model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ResolvedImageRef: "registry.example.com/first:new",
	}
	firstSpec := firstApp.Spec
	secondSource := model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ResolvedImageRef: "registry.example.com/second:new",
	}
	secondSpec := secondApp.Spec
	firstOp, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         firstApp.ID,
		DesiredSpec:   &firstSpec,
		DesiredSource: &firstSource,
	})
	mustNoErr(t, err)
	secondOp, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         secondApp.ID,
		DesiredSpec:   &secondSpec,
		DesiredSource: &secondSource,
	})
	mustNoErr(t, err)
	thirdSpec := thirdApp.Spec
	if _, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       thirdApp.ID,
		DesiredSpec: &thirdSpec,
	}); err != nil {
		t.Fatalf("create operation without source: %v", err)
	}

	opsByAppID, err := s.ListOperationsWithDesiredSourceByApps(tenant.ID, false, []string{
		firstApp.ID,
		secondApp.ID,
		thirdApp.ID,
		"",
		firstApp.ID,
	})
	mustNoErr(t, err)

	if got := opsByAppID[firstApp.ID]; len(got) != 1 || got[0].ID != firstOp.ID {
		t.Fatalf("expected first app operation %s, got %#v", firstOp.ID, got)
	}
	if got := opsByAppID[secondApp.ID]; len(got) != 1 || got[0].ID != secondOp.ID {
		t.Fatalf("expected second app operation %s, got %#v", secondOp.ID, got)
	}
	if got := opsByAppID[thirdApp.ID]; len(got) != 0 {
		t.Fatalf("expected no source operations for third app, got %#v", got)
	}
}

func TestManagedPostgresBindingIsExclusivePerService(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Binding Exclusivity Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	appA, err := s.CreateApp(tenant.ID, project.ID, "demo-a", "", model.AppSpec{
		Image:     "ghcr.io/example/demo-a:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	appB, err := s.CreateApp(tenant.ID, project.ID, "demo-b", "", model.AppSpec{
		Image:     "ghcr.io/example/demo-b:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	service, err := s.CreateBackingService(tenant.ID, project.ID, "shared-db", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	})
	mustNoErr(t, err)

	bindingA, err := s.BindBackingService(tenant.ID, appA.ID, service.ID, "", nil)
	mustNoErr(t, err)
	if _, err := s.BindBackingService(tenant.ID, appB.ID, service.ID, "", nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for second managed postgres binding, got %v", err)
	}

	if _, err := s.UnbindBackingService(bindingA.ID); err != nil {
		t.Fatalf("unbind service from app a: %v", err)
	}
	bindingB, err := s.BindBackingService(tenant.ID, appB.ID, service.ID, "", nil)
	mustNoErr(t, err)
	testkit.Requiref(t, bindingB.AppID == appB.ID, "expected binding to app b, got %s", bindingB.AppID)
}

func TestMoveAppProjectMovesOwnedPostgresAtomically(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Project Move Tenant")
	sourceProject := mustCreateProject(t, s, tenant.ID, "default", "")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:    1000,
		MemoryMebibytes:  2048,
		StorageGibibytes: 30,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}
	app, err := s.CreateApp(tenant.ID, sourceProject.ID, "dataocean", "", model.AppSpec{
		Image:     "ghcr.io/example/dataocean:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database: "dataocean",
			User:     "dataocean",
			Password: "secret",
		},
	})
	mustNoErr(t, err)
	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	if len(app.BackingServices) != 1 || len(app.Bindings) != 1 {
		t.Fatalf("expected owned postgres and binding, got services=%d bindings=%d", len(app.BackingServices), len(app.Bindings))
	}
	ownedServiceID := app.BackingServices[0].ID
	bindingID := app.Bindings[0].ID

	plan, err := s.MoveAppProject(app.ID, AppProjectMoveOptions{
		TargetProjectName:    "dataocean",
		CreateProject:        true,
		IncludeOwnedServices: true,
		OnConflict:           ProjectMoveConflictFail,
	})
	mustNoErr(t, err)
	testkit.Require(t, !plan.DryRun, "expected write plan")
	if len(plan.CreatedProjects) != 1 || plan.CreatedProjects[0].Slug != "dataocean" {
		t.Fatalf("expected created dataocean project, got %+v", plan.CreatedProjects)
	}
	if len(plan.Apps) != 1 || plan.Apps[0].ProjectID != plan.CreatedProjects[0].ID {
		t.Fatalf("expected moved app in created project, got %+v", plan.Apps)
	}
	if len(plan.BackingServices) != 1 || plan.BackingServices[0].ID != ownedServiceID || plan.BackingServices[0].ProjectID != plan.CreatedProjects[0].ID {
		t.Fatalf("expected owned service moved with app, got %+v", plan.BackingServices)
	}

	movedApp, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	if movedApp.ProjectID != plan.CreatedProjects[0].ID {
		t.Fatalf("expected app project %s, got %s", plan.CreatedProjects[0].ID, movedApp.ProjectID)
	}
	if len(movedApp.BackingServices) != 1 || movedApp.BackingServices[0].ProjectID != movedApp.ProjectID {
		t.Fatalf("expected hydrated owned service in app target project, got %+v", movedApp.BackingServices)
	}
	if len(movedApp.Bindings) != 1 || movedApp.Bindings[0].ID != bindingID || movedApp.Bindings[0].ServiceID != ownedServiceID {
		t.Fatalf("expected original binding to remain attached, got %+v", movedApp.Bindings)
	}
	services, err := s.ListBackingServices(tenant.ID, false)
	mustNoErr(t, err)
	for _, service := range services {
		testkit.Requiref(t, !(service.ID == ownedServiceID && service.ProjectID != movedApp.ProjectID), "expected service project %s, got %s", movedApp.ProjectID, service.ProjectID)
	}
}

func TestCreateAppAllowsPersistentWorkspaceOnManagedSharedRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Workspace Validation Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Workspace: &model.AppWorkspaceSpec{},
	})
	mustNoErr(t, err)
	testkit.Requiref(t, app.Spec.RuntimeID == "runtime_managed_shared", "expected runtime_managed_shared, got %q", app.Spec.RuntimeID)
	testkit.Require(t, app.Spec.Workspace != nil, "expected workspace to be preserved")
}

func TestCreateAppAllowsPersistentStorageOnManagedSharedRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Persistent Storage Validation Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mounts: []model.AppPersistentStorageMount{
				{
					Kind:        model.AppPersistentStorageMountKindFile,
					Path:        "/home/api.yaml",
					SeedContent: "providers: []\n",
				},
				{
					Kind: model.AppPersistentStorageMountKindDirectory,
					Path: "/home/data",
				},
			},
		},
	})
	mustNoErr(t, err)
	if app.Spec.PersistentStorage == nil || len(app.Spec.PersistentStorage.Mounts) != 2 {
		t.Fatalf("expected persistent storage to be preserved, got %+v", app.Spec.PersistentStorage)
	}
}

func TestCreateAppDefaultsSmallCPURequestGuaranteeWhenNotSpecified(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Unbounded App Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	if app.Spec.Resources == nil || app.Spec.Resources.CPUMilliCores != model.DefaultManagedAppCPUMilliCores {
		t.Fatalf("expected default app CPU request guarantee, got %+v", app.Spec.Resources)
	}
	if app.Spec.Resources.CPULimitMilliCores != 0 || app.Spec.Resources.MemoryMebibytes != 0 || app.Spec.Resources.MemoryLimitMebibytes != 0 {
		t.Fatalf("expected CPU guarantee without implicit CPU or memory limits, got %+v", *app.Spec.Resources)
	}
}

func TestCreateCriticalAppDefaultsCriticalCPURequestGuarantee(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Critical App Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "critical", "", model.AppSpec{
		Image: "ghcr.io/example/critical:latest", Ports: []int{8080}, Replicas: 1,
		RuntimeID: "runtime_managed_shared", WorkloadClass: model.WorkloadClassCritical,
	})
	mustNoErr(t, err)
	if app.Spec.Resources == nil || app.Spec.Resources.CPUMilliCores != 100 || app.Spec.Resources.CPULimitMilliCores != 0 {
		t.Fatalf("expected 100m critical CPU guarantee without implicit limit, got %+v", app.Spec.Resources)
	}
}

func TestBillingPriceBookCalibratesTwoCPUFourGiThirtyGiNearFourDollars(t *testing.T) {
	t.Parallel()

	monthlyEstimate := billingMonthlyEstimateMicroCents(model.TenantBilling{
		ManagedCap: model.BillingResourceSpec{
			CPUMilliCores:    2000,
			MemoryMebibytes:  4096,
			StorageGibibytes: 30,
		},
		PriceBook: model.DefaultBillingPriceBook(),
	})

	testkit.Requiref(t, !(monthlyEstimate < 399_000_000 || monthlyEstimate > 401_000_000), "expected 2 cpu / 4 GiB / 30 GiB monthly estimate near $4.00, got %d microcents", monthlyEstimate)
}

func TestAppEffectiveResourcesIncludeWorkspaceStorage(t *testing.T) {
	t.Parallel()

	compute := model.DefaultManagedAppResources()
	got := appEffectiveResources(model.AppSpec{
		Resources: &compute,
		Workspace: &model.AppWorkspaceSpec{},
	})

	want := model.BillingResourceSpec{
		CPUMilliCores:    compute.CPUMilliCores,
		MemoryMebibytes:  compute.MemoryMebibytes,
		StorageGibibytes: 10,
	}
	testkit.Requiref(t, got == want, "expected workspace billing resources %+v, got %+v", want, got)
}

func TestAppEffectiveResourcesIncludePersistentStorage(t *testing.T) {
	t.Parallel()

	compute := model.DefaultManagedAppResources()
	got := appEffectiveResources(model.AppSpec{
		Resources: &compute,
		PersistentStorage: &model.AppPersistentStorageSpec{
			StorageSize: "12Gi",
			Mounts: []model.AppPersistentStorageMount{
				{
					Kind: model.AppPersistentStorageMountKindDirectory,
					Path: "/home/data",
				},
			},
		},
	})

	want := model.BillingResourceSpec{
		CPUMilliCores:    compute.CPUMilliCores,
		MemoryMebibytes:  compute.MemoryMebibytes,
		StorageGibibytes: 12,
	}
	testkit.Requiref(t, got == want, "expected persistent storage billing resources %+v, got %+v", want, got)
}

func TestAppEffectiveResourcesDoNotChargeSharedProjectRWXPerApp(t *testing.T) {
	t.Parallel()

	compute := model.DefaultManagedAppResources()
	got := appEffectiveResources(model.AppSpec{
		Resources: &compute,
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mode:        model.AppPersistentStorageModeSharedProjectRWX,
			StorageSize: "12Gi",
			Mounts: []model.AppPersistentStorageMount{
				{
					Kind: model.AppPersistentStorageMountKindDirectory,
					Path: "/workspace",
				},
			},
		},
	})

	want := model.BillingResourceSpec{
		CPUMilliCores:    compute.CPUMilliCores,
		MemoryMebibytes:  compute.MemoryMebibytes,
		StorageGibibytes: 0,
	}
	testkit.Requiref(t, got == want, "expected shared project RWX storage to avoid per-app billing %+v, got %+v", want, got)
}

func TestSyncTenantBillingImageStorageContributesToCommittedStorageAndEstimate(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Image Billing Tenant")

	summary, err := s.syncTenantBillingImageStorage(tenant.ID, 5)
	mustNoErr(t, err)

	if got := summary.ManagedCommitted.StorageGibibytes; got != 5 {
		t.Fatalf("expected committed image storage 5 GiB, got %d", got)
	}
	if got := summary.HourlyRateMicroCents; got != billingHourlyRateMicroCentsWithCommittedStorage(model.TenantBilling{
		ManagedCap: model.DefaultTenantFreeManagedCap(),
		PriceBook:  model.DefaultBillingPriceBook(),
	}, 5) {
		t.Fatalf("expected hourly rate to include image storage, got %d", got)
	}
	if got := summary.MonthlyEstimateMicroCents; got != billingMonthlyEstimateMicroCentsWithCommittedStorage(model.TenantBilling{
		ManagedCap: model.DefaultTenantFreeManagedCap(),
		PriceBook:  model.DefaultBillingPriceBook(),
	}, 5) {
		t.Fatalf("expected monthly estimate to include image storage, got %d", got)
	}
	testkit.Require(t, !summary.OverCap, "expected image storage matching the default saved envelope not to mark billing over-cap")
}

func TestSetTenantBillingBalanceRecordsSignedAdjustments(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Balance Adjustment Tenant")

	metadata := map[string]string{
		"source":     "platform-admin",
		"actor_type": model.ActorTypeBootstrap,
		"actor_id":   "bootstrap-admin",
	}

	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{}); err != nil {
		t.Fatalf("pause managed billing before balance adjustments: %v", err)
	}

	if _, err := s.SetTenantBillingBalance(tenant.ID, 0, metadata); err != nil {
		t.Fatalf("set balance to zero: %v", err)
	}
	if _, err := s.SetTenantBillingBalance(tenant.ID, 1000, metadata); err != nil {
		t.Fatalf("set balance to 1000 cents: %v", err)
	}
	summary, err := s.SetTenantBillingBalance(tenant.ID, 300, metadata)
	mustNoErr(t, err)

	testkit.Requiref(t, summary.BalanceMicroCents == 300*microCentsPerCent, "expected final balance 300 cents, got %d microcents", summary.BalanceMicroCents)
	if len(summary.Events) < 3 {
		t.Fatalf("expected at least 3 billing events, got %+v", summary.Events)
	}

	latest := summary.Events[0]
	testkit.Requiref(t, latest.Type == model.BillingEventTypeBalanceAdjusted, "expected latest event type %q, got %q", model.BillingEventTypeBalanceAdjusted, latest.Type)
	testkit.Requiref(t, latest.AmountMicroCents == -700*microCentsPerCent, "expected latest delta -700 cents, got %d microcents", latest.AmountMicroCents)
	testkit.Requiref(t, latest.BalanceAfterMicroCents == 300*microCentsPerCent, "expected latest balance after 300 cents, got %d microcents", latest.BalanceAfterMicroCents)
	testkit.Requiref(t, latest.Metadata["source"] == "platform-admin", "expected latest event source metadata, got %+v", latest.Metadata)

	previous := summary.Events[1]
	testkit.Requiref(t, previous.Type == model.BillingEventTypeBalanceAdjusted, "expected previous event type %q, got %q", model.BillingEventTypeBalanceAdjusted, previous.Type)
	testkit.Requiref(t, previous.AmountMicroCents == 1000*microCentsPerCent, "expected previous delta +1000 cents, got %d microcents", previous.AmountMicroCents)
	testkit.Requiref(t, previous.BalanceAfterMicroCents == 1000*microCentsPerCent, "expected previous balance after 1000 cents, got %d microcents", previous.BalanceAfterMicroCents)

	noOpSummary, err := s.SetTenantBillingBalance(tenant.ID, 300, metadata)
	mustNoErr(t, err)
	if len(noOpSummary.Events) != len(summary.Events) {
		t.Fatalf("expected no-op balance set to avoid creating a new event, got %+v", noOpSummary.Events)
	}
	if noOpSummary.Events[0].ID != latest.ID {
		t.Fatalf("expected no-op balance set to keep latest event %s, got %s", latest.ID, noOpSummary.Events[0].ID)
	}
}

func TestBillingRejectsLoweringCapBelowCurrentCommitted(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Billing Overcap Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	appResources := model.DefaultManagedAppResources()
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		Resources: &appResources,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)

	doubleAppCap := model.BillingResourceSpec{
		CPUMilliCores:   model.DefaultManagedAppResources().CPUMilliCores * 2,
		MemoryMebibytes: model.DefaultManagedAppResources().MemoryMebibytes * 2,
	}
	if _, err := s.UpdateTenantBilling(tenant.ID, doubleAppCap); err != nil {
		t.Fatalf("update billing: %v", err)
	}
	if _, err := s.TopUpTenantBilling(tenant.ID, 500, "seed"); err != nil {
		t.Fatalf("top up billing: %v", err)
	}

	deploySpec := app.Spec
	deploySpec.Replicas = 2
	deployOp, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &deploySpec,
	})
	mustNoErr(t, err)
	if _, err := s.CompleteManagedOperation(deployOp.ID, "/tmp/demo.yaml", "done"); err != nil {
		t.Fatalf("complete deploy operation: %v", err)
	}

	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpecFromResourceSpec(model.DefaultManagedAppResources())); !errors.Is(err, ErrBillingCapExceeded) {
		t.Fatalf("expected ErrBillingCapExceeded when lowering cap below committed resources, got %v", err)
	}
}

func TestCreateBackingServiceRejectsManagedCapacityBeyondCap(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Backing Service Billing Cap Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{}); err != nil {
		t.Fatalf("set billing cap: %v", err)
	}

	if _, err := s.CreateBackingService(tenant.ID, project.ID, "shared-db", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{
			Database:  "demo",
			User:      "demo",
			Password:  "secret",
			RuntimeID: "runtime_managed_shared",
		},
	}); !errors.Is(err, ErrBillingCapExceeded) {
		t.Fatalf("expected ErrBillingCapExceeded, got %v", err)
	}
}

func TestBindBackingServiceRejectsManagedCapacityBeyondCap(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Binding Billing Cap Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	appResources := model.DefaultManagedAppResources()
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		Resources: &appResources,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpecFromResourceSpec(appResources)); err != nil {
		t.Fatalf("set billing cap: %v", err)
	}

	deploySpec := app.Spec
	deployOp, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &deploySpec,
	})
	mustNoErr(t, err)
	if _, err := s.CompleteManagedOperation(deployOp.ID, "/tmp/demo.yaml", "done"); err != nil {
		t.Fatalf("complete deploy operation: %v", err)
	}

	service, err := s.CreateBackingService(tenant.ID, project.ID, "shared-db", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	})
	mustNoErr(t, err)

	if _, err := s.BindBackingService(tenant.ID, app.ID, service.ID, "", nil); !errors.Is(err, ErrBillingCapExceeded) {
		t.Fatalf("expected ErrBillingCapExceeded, got %v", err)
	}
}

func TestCreateAppWithInlineManagedPostgresRejectsManagedCapacityBeyondCap(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Inline Postgres Billing Cap Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{}); err != nil {
		t.Fatalf("set billing cap: %v", err)
	}

	if _, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	}); !errors.Is(err, ErrBillingCapExceeded) {
		t.Fatalf("expected ErrBillingCapExceeded, got %v", err)
	}
}
