package api

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestGetOperationDiagnosisExplainsMissingManagedImage(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, _, _, app, fakeRegistry, _, newImageRef, _ := setupAppImagesTestServer(t)
	missing := fakeRegistry.images[newImageRef]
	missing.Exists = false
	missing.SizeBytes = 0
	missing.BlobSizes = nil
	fakeRegistry.images[newImageRef] = missing

	app, err := stateStore.GetApp(app.ID)
	mustNoErr(t, err)

	spec := app.Spec
	source := app.Source
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:        app.TenantID,
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeAPIKey,
		RequestedByID:   "tester",
		AppID:           app.ID,
		DesiredSpec:     &spec,
		DesiredSource:   source,
	})
	mustNoErr(t, err)

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/diagnosis", apiKey, nil, http.StatusOK)

	var response struct {
		Diagnosis model.OperationDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Diagnosis.Category == "deploy-image-missing", "expected deploy-image-missing diagnosis, got %+v", response.Diagnosis)
	for _, want := range []string{
		newImageRef,
		app.Spec.Image,
		"fugue app logs build demo",
		"fugue app overview demo",
	} {
		testkit.Requiref(t, strings.Contains(response.Diagnosis.Summary+"\n"+response.Diagnosis.Hint, want), "expected diagnosis to contain %q, got %+v", want, response.Diagnosis)
	}
}

func TestDiagnosePendingImageReplicationDoesNotReportQueueETA(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Replication Diagnosis Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "replication-diagnosis", "")
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "replication-app", "", model.AppSpec{Image: "nginx:latest", Replicas: 1})
	mustNoErr(t, err)
	spec := app.Spec
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &spec,
	})
	mustNoErr(t, err)
	if _, claimed, err := stateStore.TryClaimPendingOperation(op.ID); err != nil || !claimed {
		t.Fatalf("claim operation: claimed=%v err=%v", claimed, err)
	}
	if _, err := stateStore.RequeueManagedOperation(op.ID, model.OperationResultDeployImageReplicationPending+": image is being replicated"); err != nil {
		t.Fatalf("requeue operation: %v", err)
	}
	op, err = stateStore.GetOperation(op.ID)
	mustNoErr(t, err)
	server := &Server{store: stateStore}
	diagnosis, err := server.diagnosePendingOperation(op, model.App{}, false)
	mustNoErr(t, err)
	testkit.Requiref(t, diagnosis.Category == "deploy-image-replication-pending", "category = %q, want deploy-image-replication-pending", diagnosis.Category)
	if diagnosis.ControllerLane != nil {
		t.Fatalf("expected no queue ETA for replication wait, got %+v", diagnosis.ControllerLane)
	}
}

func TestDiagnosePendingGitHubTopologyDeployUsesBoundApp(t *testing.T) {
	t.Parallel()
	st := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, st, "Topology Diagnosis")
	project := mustCreateProject(t, st, tenant.ID, "topology-diagnosis", "")
	source := model.AppSource{
		Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/fixture",
		RepoBranch: "main", CommitSHA: "old", ComposeService: "worker",
	}
	providerSpec := model.AppSpec{
		RuntimeID: "runtime_managed_shared", Image: "nginx:latest", Replicas: 1,
		ComposeRuntime: &model.AppComposeRuntime{
			GitHubTopologyManaged: true, Readiness: &model.AppExecReadiness{Command: []string{"true"}},
		},
	}
	provider, err := st.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "current-worker", "", providerSpec, source)
	mustNoErr(t, err)
	retired, err := st.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "retired-worker", "", model.AppSpec{
		RuntimeID: providerSpec.RuntimeID, Image: "nginx:latest", Replicas: 1,
	}, source)
	mustNoErr(t, err)
	mustNoErr(t, st.SyncManagedAppObservedStatus(retired.ID, "disabled", 0, "", nil, nil, nil))
	now := time.Now().UTC()
	mustNoErr(t, st.SyncManagedAppObservedStatus(provider.ID, "deployed", 1, "", &now, &now, nil))
	target := source
	target.CommitSHA = "target"
	activation, err := st.CreateOperation(model.Operation{
		TenantID: tenant.ID, AppID: provider.ID, Type: model.OperationTypeDeploy,
		DesiredSpec: &providerSpec, DesiredSource: &target,
	})
	mustNoErr(t, err)
	source.ComposeService = "web"
	app, err := st.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "web", "", model.AppSpec{
		RuntimeID: providerSpec.RuntimeID, Image: "nginx:latest", Replicas: 1,
	}, source)
	mustNoErr(t, err)
	target.ComposeService = "web"
	target.ComposeDependsOn = []string{"worker"}
	spec := app.Spec
	spec.ComposeRuntime = &model.AppComposeRuntime{
		GitHubTopologyManaged: true, GitHubDependencyApps: map[string]string{"worker": provider.ID},
		HealthyServices: []string{"worker"},
	}
	op := model.Operation{
		TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy,
		RequestedByID: model.OperationRequestedByGitHubSyncController,
		CreatedAt:     now, DesiredSource: &target, DesiredSpec: &spec,
	}
	server := &Server{store: st}
	diagnosis, err := server.diagnosePendingOperation(op, app, true)
	mustNoErr(t, err)
	testkit.Requiref(t, !(diagnosis.Category != "compose-dependency-active" || !strings.Contains(diagnosis.Summary, "target") ||
		len(diagnosis.BlockedBy) != 1 || diagnosis.BlockedBy[0].OperationID != activation.ID ||
		diagnosis.BlockedBy[0].AppName != provider.Name), "expected the bound app's deploy as blocker, got %+v", diagnosis)
	op.RequestedByID = "manual"
	diagnosis, err = server.diagnosePendingOperation(op, app, true)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(diagnosis.BlockedBy) != 1 || diagnosis.BlockedBy[0].AppID != provider.ID), "manual deployment should use the same bound app, got %+v", diagnosis)
}

func TestDiagnoseFailedOperationExplainsMissingManifest(t *testing.T) {
	t.Parallel()

	server := &Server{
		registryPushBase: "registry.push.example",
		registryPullBase: "registry.fugue.internal:5000",
	}
	app := model.App{
		ID:   "app-demo",
		Name: "demo",
		Spec: model.AppSpec{
			Image: "10.128.0.2:30500/fugue-apps/example-demo@sha256:abc123",
		},
	}
	spec := app.Spec
	source := model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ResolvedImageRef: "registry.push.example/fugue-apps/example-demo@sha256:abc123",
	}
	op := model.Operation{
		Type:          model.OperationTypeDeploy,
		Status:        model.OperationStatusFailed,
		AppID:         app.ID,
		DesiredSpec:   &spec,
		DesiredSource: &source,
		ErrorMessage:  "resolve image digest: MANIFEST_UNKNOWN: manifest unknown",
	}

	diagnosis, err := server.diagnoseFailedOperation(context.Background(), op, app, true)
	mustNoErr(t, err)
	testkit.Requiref(t, diagnosis.Category == "image-manifest-missing", "expected image-manifest-missing, got %+v", diagnosis)
	joinedEvidence := strings.Join(diagnosis.Evidence, "\n")
	for _, want := range []string{
		"10.128.0.2:30500/fugue-apps/example-demo@sha256:abc123",
		"registry.push.example/fugue-apps/example-demo@sha256:abc123",
	} {
		if !strings.Contains(joinedEvidence, want) {
			t.Fatalf("expected evidence to contain %q, got %+v", want, diagnosis.Evidence)
		}
	}
}

func TestOperationDiagnosisIncludesControllerLaneOccupants(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Lane Diagnosis Tenant")
	raiseManagedTestCap(t, stateStore, tenant.ID)
	project := mustCreateProject(t, stateStore, tenant.ID, "ops", "")
	_, apiKey := mustCreateAPIKey(t, stateStore, tenant.ID, "reader", []string{"app.read"})
	appA, err := stateStore.CreateApp(tenant.ID, project.ID, "active", "", model.AppSpec{Image: "ghcr.io/example/active", Replicas: 1, RuntimeID: "runtime_managed_shared"})
	mustNoErr(t, err)
	appB, err := stateStore.CreateApp(tenant.ID, project.ID, "pending", "", model.AppSpec{Image: "ghcr.io/example/pending", Replicas: 1, RuntimeID: "runtime_managed_shared"})
	mustNoErr(t, err)
	activeSpec := appA.Spec
	activeOp, err := stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, AppID: appA.ID, DesiredSpec: &activeSpec})
	mustNoErr(t, err)
	claimed, found, err := stateStore.TryClaimPendingOperation(activeOp.ID)
	testkit.Requiref(t, !(err != nil || !found), "claim active op found=%v err=%v", found, err)
	pendingSpec := appB.Spec
	pendingOp, err := stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, AppID: appB.ID, DesiredSpec: &pendingSpec})
	mustNoErr(t, err)

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+pendingOp.ID+"/diagnosis", apiKey, nil, http.StatusOK)
	var response struct {
		Diagnosis model.OperationDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, recorder, &response)
	if response.Diagnosis.ControllerLane == nil {
		t.Fatalf("expected controller lane diagnosis, got %+v", response.Diagnosis)
	}
	testkit.Requiref(t, response.Diagnosis.ControllerLane.Lane == model.OperationControllerLaneForegroundActivate, "unexpected lane: %+v", response.Diagnosis.ControllerLane)
	testkit.Requiref(t, !(len(response.Diagnosis.ControllerLane.Active) != 1 || response.Diagnosis.ControllerLane.Active[0].OperationID != claimed.ID), "expected active lane occupant %s, got %+v", claimed.ID, response.Diagnosis.ControllerLane.Active)
}

func TestGetOperationDiagnosisExplainsBuilderPlacementFailure(t *testing.T) {
	stateStore, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	observedAt := time.Now().UTC().Add(-time.Hour)
	inspection := model.BuilderPlacementInspection{
		ObservedAt:    &observedAt,
		Profile:       "heavy",
		BuildStrategy: "dockerfile",
		Demand: model.BuilderResourceSnapshot{
			CPUMilli:       750,
			MemoryBytes:    1 << 30,
			EphemeralBytes: 3 << 30,
		},
		Reservations: []model.BuilderPlacementReservationInspection{
			{Name: "reservation-a", NodeName: "gcp1"},
		},
		Locks: []model.BuilderPlacementLockInspection{
			{Name: "lock-gcp1", NodeName: "gcp1", HolderIdentity: "build-demo"},
		},
		Nodes: []model.BuilderPlacementNodeInspection{
			{NodeName: "gcp1", Eligible: false, Ready: true, Reasons: []string{"DiskPressure=True"}},
			{NodeName: "gcp2", Eligible: true, Ready: true, Rank: 1},
		},
	}

	source := model.AppSource{
		Type:          model.AppSourceTypeUpload,
		BuildStrategy: model.AppBuildStrategyDockerfile,
	}
	spec := app.Spec
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:        app.TenantID,
		Type:            model.OperationTypeImport,
		RequestedByType: model.ActorTypeAPIKey,
		RequestedByID:   "tester",
		AppID:           app.ID,
		DesiredSpec:     &spec,
		DesiredSource:   &source,
	})
	mustNoErr(t, err)
	op, err = stateStore.FailOperation(op.ID, "select builder placement: no eligible builder nodes for profile heavy")
	mustNoErr(t, err)
	_, err = stateStore.RecordOperationEvidence(model.OperationEvidence{
		TenantID: app.TenantID, AppID: app.ID, OperationID: op.ID,
		Type: model.OperationEvidenceTypeBuildAttempt, Source: "import_controller", Severity: "error", Confidence: "confirmed",
		ObservedAt: observedAt, Summary: "Build attempt rejected", PayloadVersion: 1,
		Payload: map[string]any{"build_attempt": model.BuilderAttemptEvidence{Attempt: 3, Outcome: "rejected"},
			"builder_diagnostics": map[string]any{"builder_placement": inspection}},
	})
	mustNoErr(t, err)

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/diagnosis", apiKey, nil, http.StatusOK)

	var response struct {
		Diagnosis model.OperationDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Diagnosis.Category == "builder-no-eligible-nodes", "expected builder-no-eligible-nodes diagnosis, got %+v", response.Diagnosis)
	if response.Diagnosis.BuilderPlacement == nil {
		t.Fatalf("expected builder placement inspection, got %+v", response.Diagnosis)
	}
	testkit.Requiref(t, response.Diagnosis.BuilderPlacement.Profile == "heavy", "expected heavy builder profile, got %+v", response.Diagnosis.BuilderPlacement)
	testkit.Require(t, response.Diagnosis.BuilderPlacement.ObservedAt.Equal(observedAt), "diagnosis replaced the historical observation with current state")
	joinedEvidence := strings.Join(response.Diagnosis.Evidence, "\n")
	for _, want := range []string{
		"active builder reservations: reservation-a@gcp1",
		"active builder locks: gcp1 held by build-demo",
		"excluded nodes: gcp1: DiskPressure=True",
	} {
		if !strings.Contains(joinedEvidence, want) {
			t.Fatalf("expected evidence to contain %q, got %+v", want, response.Diagnosis.Evidence)
		}
	}
	if category := diagnosisBuilderPlacementCategory("select builder placement: no eligible builder nodes: insufficient resources for profile heavy (minimum memory=536870912 bytes)"); category != "builder-insufficient-resources" {
		t.Fatalf("capacity failure mislabeled as node eligibility: %s", category)
	}
	if summary := diagnosisBuilderPlacementSummary("builder-insufficient-resources", "heavy", "dockerfile", ""); !strings.Contains(summary, "unreserved") || strings.Contains(summary, "readiness") {
		t.Fatalf("capacity failure got misleading diagnosis: %s", summary)
	}
	// A later rejection without a snapshot must never inherit an earlier retry's
	// profile, OOM floor, storage tier or node observations.
	_, err = stateStore.RecordOperationEvidence(model.OperationEvidence{
		TenantID: app.TenantID, AppID: app.ID, OperationID: op.ID,
		Type: model.OperationEvidenceTypeBuildAttempt, Source: "import_controller", Severity: "error", Confidence: "confirmed",
		Summary: "Build attempt 4 rejected", PayloadVersion: 1,
		Payload: map[string]any{"build_attempt": model.BuilderAttemptEvidence{Attempt: 4, Outcome: "rejected"}},
	})
	mustNoErr(t, err)
	recorder = performJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/diagnosis", apiKey, nil)
	response.Diagnosis = model.OperationDiagnosis{}
	mustDecodeJSON(t, recorder, &response)
	if response.Diagnosis.BuilderPlacement != nil || response.Diagnosis.Confidence != model.OperationEvidenceConfidenceInsufficientEvidence || len(response.Diagnosis.MissingEvidence) == 0 {
		t.Fatalf("later attempt inherited stale admission inputs: %+v", response.Diagnosis)
	}
}

func TestLegacyBuilderAdmissionDiagnosisDoesNotGuessAutoProfile(t *testing.T) {
	state, server, key, app, op := setupOperationEvidenceAPITest(t)
	_, err := state.FailOperation(op.ID, "select builder placement: builder_memory_not_increased: no eligible memory allocation")
	mustNoErr(t, err)
	response := performJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/diagnosis", key, nil)
	var payload struct {
		Diagnosis model.OperationDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, response, &payload)
	if response.Code != http.StatusOK || payload.Diagnosis.BuilderPlacement != nil || payload.Diagnosis.Confidence != model.OperationEvidenceConfidenceInsufficientEvidence || len(payload.Diagnosis.MissingEvidence) == 0 {
		t.Fatalf("legacy failure was reconstructed from guessed config: %+v app=%s", payload, app.ID)
	}
}

func TestOperationDiagnosisOmitsUnrelatedFailedBackup(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Backup Diagnosis Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "ops", "")
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: "runtime_managed_shared",
		Replicas:  1,
	})
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, stateStore, tenant.ID, "reader", []string{"app.read"})
	backend, err := stateStore.CreateBackupBackend(model.BackupBackend{
		Name:     "r2",
		Provider: model.DataBackendProviderCloudflareR2,
		Bucket:   "bucket",
		Endpoint: "https://example.r2.cloudflarestorage.com",
	})
	mustNoErr(t, err)
	target := model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID, Database: "appdb"}
	policy, err := stateStore.UpsertBackupPolicy(model.BackupPolicy{
		TenantID:  tenant.ID,
		ProjectID: project.ID,
		AppID:     app.ID,
		Name:      "app-db",
		Target:    target,
		BackendID: backend.ID,
		Enabled:   true,
		Status:    model.BackupPolicyStatusActive,
		Schedule:  model.BackupDefaultSchedule,
	})
	mustNoErr(t, err)
	run, err := stateStore.CreateBackupRun(model.BackupRun{
		PolicyID:     policy.ID,
		TenantID:     tenant.ID,
		ProjectID:    project.ID,
		AppID:        app.ID,
		Target:       target,
		BackendID:    backend.ID,
		Trigger:      model.BackupRunTriggerManual,
		Status:       model.BackupRunStatusFailed,
		ErrorCode:    "pg_dump_failed",
		ErrorMessage: "pg_dump exited non-zero",
	})
	mustNoErr(t, err)
	runs, err := stateStore.ListBackupRuns(store.BackupRunFilter{AppID: app.ID, PlatformAdmin: true, Limit: 20})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(runs) != 1 || runs[0].ID != run.ID), "expected failed backup run to be app-visible, got %+v", runs)
	spec := app.Spec
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &spec,
	})
	mustNoErr(t, err)
	op, err = stateStore.FailOperation(op.ID, "deploy failed")
	mustNoErr(t, err)

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/diagnosis", apiKey, nil, http.StatusOK)

	var response struct {
		Diagnosis model.OperationDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, recorder, &response)
	joinedEvidence := strings.Join(response.Diagnosis.Evidence, "\n")
	for _, want := range []string{"backup failed", run.ID, "pg_dump_failed"} {
		if strings.Contains(joinedEvidence, want) {
			t.Fatalf("unrelated backup evidence %q leaked into the diagnosis: %+v", want, response.Diagnosis)
		}
	}
	testkit.Requiref(t, !strings.Contains(response.Diagnosis.Hint, "fugue app backup status/show"), "unrelated backup hint: %+v", response.Diagnosis)
}

func TestOperationLaneDoesNotPromiseAnOverdueEstimate(t *testing.T) {
	now := time.Now()
	median := 60
	recent := now.Add(-10 * time.Second)
	overdue := now.Add(-60 * time.Second)
	known := operationLaneOccupant(model.Operation{StartedAt: &recent}, model.App{}, now, &median)
	if estimate := operationLaneQueueEstimate(2, &median, []model.OperationControllerLaneOccupant{known}); estimate == nil || *estimate != 110 {
		t.Fatalf("expected a 110s queue estimate, got %v", estimate)
	}
	for _, started := range []*time.Time{nil, &overdue} {
		unknown := operationLaneOccupant(model.Operation{StartedAt: started}, model.App{}, now, &median)
		testkit.Require(t, !(unknown.EstimatedSecondsRemaining != nil || operationLaneQueueEstimate(2, &median, []model.OperationControllerLaneOccupant{known, unknown}) != nil), "unknown elapsed or overdue blocker cannot produce an ETA")
	}
}
