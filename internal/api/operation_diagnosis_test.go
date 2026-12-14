package api

import (
	"context"
	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/operationqueue/policy"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestGetOperationDiagnosisExplainsMissingManagedImage(t *testing.T) {
	t.Parallel()
	stateStore, server, apiKey, _, _, app, fakeRegistry, _, newImageRef, _ := setupAppImagesTestServer(t)
	missing := fakeRegistry.images[newImageRef]
	missing.Exists = false
	missing.SizeBytes = 0
	missing.BlobSizes = nil
	fakeRegistry.images[newImageRef] = missing
	app = testkit.Must(stateStore.GetApp(app.ID))(t)
	spec := app.Spec
	source := app.Source
	op := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDeploy, RequestedByType: model.ActorTypeAPIKey, RequestedByID: "tester", AppID: app.ID, DesiredSpec: &spec, DesiredSource: source}))(t)
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/diagnosis", apiKey, nil, http.StatusOK)
	var response struct {
		Diagnosis model.OperationDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Diagnosis.Category == "deploy-image-missing", "expected deploy-image-missing diagnosis, got %+v", response.Diagnosis)
	testkit.ContainsAll(t, response.Diagnosis.Summary+"\n"+response.Diagnosis.Hint, newImageRef, app.Spec.Image, "fugue app logs build demo", "fugue app overview demo")
}

func TestDiagnosePendingImageReplicationDoesNotReportQueueETA(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Replication Diagnosis Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "replication-diagnosis", "")
	app := testkit.Must(stateStore.CreateApp(tenant.ID, project.ID, "replication-app", "", model.AppSpec{Image: "nginx:latest", Replicas: 1}))(t)
	spec := app.Spec
	op := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &spec}))(t)
	op, claimed, err := queuetest.Start(stateStore.OperationQueue(), op)
	if err != nil || !claimed {
		t.Fatalf("claim operation: claimed=%v err=%v", claimed, err)
	}
	testkit.NoErr(t, testkit.Err(stateStore.DeferManagedOperation(op, model.WaitImageReplication, "preparing replica")), "requeue operation")
	op = testkit.Must(stateStore.GetOperation(op.ID))(t)
	server := &Server{store: stateStore}
	diagnosis := testkit.Must(server.diagnoseOperation(t.Context(), model.Principal{TenantID: op.TenantID}, op))(t)
	testkit.Requiref(t, diagnosis.Category == "deploy-image-replication-pending", "category = %q, want deploy-image-replication-pending", diagnosis.Category)
	testkit.Requiref(t, diagnosis.ControllerLane == nil, "expected no queue ETA for replication wait, got %+v", diagnosis.ControllerLane)
}

func TestDiagnosePendingGitHubTopologyDeployUsesBoundApp(t *testing.T) {
	t.Parallel()
	st := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, st, "Topology Diagnosis")
	project := mustCreateProject(t, st, tenant.ID, "topology-diagnosis", "")
	source := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/fixture", RepoBranch: "main", CommitSHA: "old", ComposeService: "worker"}
	providerSpec := model.AppSpec{RuntimeID: "runtime_managed_shared", Image: "nginx:latest", Replicas: 1, ComposeRuntime: &model.AppComposeRuntime{GitHubTopologyManaged: true, Readiness: &model.AppExecReadiness{Command: []string{"true"}}}}
	provider := testkit.Must(st.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "current-worker", "", providerSpec, source))(t)
	retired := testkit.Must(st.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "retired-worker", "", model.AppSpec{RuntimeID: providerSpec.RuntimeID, Image: "nginx:latest", Replicas: 1}, source))(t)
	mustNoErr(t, st.SyncManagedAppObservedStatus(retired.ID, "disabled", 0, "", nil, nil, nil))
	now := time.Now().UTC()
	mustNoErr(t, st.SyncManagedAppObservedStatus(provider.ID, "deployed", 1, "", &now, &now, nil))
	target := source
	target.CommitSHA = "target"
	activation := testkit.Must(st.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: provider.ID, Type: model.OperationTypeDeploy, DesiredSpec: &providerSpec, DesiredSource: &target}))(t)
	source.ComposeService = "web"
	app := testkit.Must(st.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "web", "", model.AppSpec{RuntimeID: providerSpec.RuntimeID, Image: "nginx:latest", Replicas: 1}, source))(t)
	target.ComposeService = "web"
	target.ComposeDependsOn = []string{"worker"}
	spec := app.Spec
	spec.ComposeRuntime = &model.AppComposeRuntime{GitHubTopologyManaged: true, GitHubDependencyApps: map[string]string{"worker": provider.ID}, HealthyServices: []string{"worker"}}
	op := model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, RequestedByID: model.OperationRequestedByGitHubSyncController, CreatedAt: now, DesiredSource: &target, DesiredSpec: &spec}
	op = testkit.Must(st.CreateOperation(op))(t)
	op.UpdatedAt = op.UpdatedAt.Truncate(time.Microsecond).Add(1 * time.Nanosecond)
	server := &Server{store: st}
	diagnosis := testkit.Must(server.diagnoseOperation(t.Context(), model.Principal{TenantID: tenant.ID}, op))(t)
	testkit.Requiref(t, !(diagnosis.Category != "compose-dependency-active" || !strings.Contains(diagnosis.Summary, "target") || len(diagnosis.BlockedBy) != 1 || diagnosis.BlockedBy[0].OperationID != activation.ID || diagnosis.BlockedBy[0].AppName != provider.Name), "expected the bound app's deploy as blocker, got %+v", diagnosis)
	if diagnosis.QueueDecision != "dependency_wait" || diagnosis.ControllerLane == nil || diagnosis.ControllerLane.QueuePosition != 0 || diagnosis.ControllerLane.EstimatedSecondsRemaining != nil {
		t.Fatalf("blocked operation cannot have a ready position or ETA: %+v", diagnosis)
	}
	op.RequestedByID = "manual"
	// A different requester means a different lane. Evaluate this alternative
	// against an explicit snapshot rather than an inconsistent database row.
	snapshot := policy.NewSnapshot([]model.Operation{activation, op}, []model.App{app, provider, retired})
	diagnosis = testkit.Must(diagnosePendingOperation(op, app, true, diagnosisQueue{snapshot: snapshot, decision: snapshot.Evaluate(op, now)}))(t)
	testkit.Requiref(t, !(len(diagnosis.BlockedBy) != 1 || diagnosis.BlockedBy[0].AppID != provider.ID), "manual deployment should use the same bound app, got %+v", diagnosis)
}

func TestDiagnoseFailedOperationExplainsMissingManifest(t *testing.T) {
	t.Parallel()
	server := &Server{registryPushBase: "registry.push.example", registryPullBase: "registry.fugue.internal:5000"}
	app := model.App{ID: "app-demo", Name: "demo", Spec: model.AppSpec{Image: "10.128.0.2:30500/fugue-apps/example-demo@sha256:abc123"}}
	spec := app.Spec
	source := model.AppSource{Type: model.AppSourceTypeDockerImage, ResolvedImageRef: "registry.push.example/fugue-apps/example-demo@sha256:abc123"}
	op := model.Operation{Type: model.OperationTypeDeploy, Status: model.OperationStatusFailed, AppID: app.ID, DesiredSpec: &spec, DesiredSource: &source, ErrorMessage: "resolve image digest: MANIFEST_UNKNOWN: manifest unknown"}
	diagnosis := testkit.Must(server.diagnoseFailedOperation(context.Background(), op, app, true))(t)
	testkit.Requiref(t, diagnosis.Category == "image-manifest-missing", "expected image-manifest-missing, got %+v", diagnosis)
	joinedEvidence := strings.Join(diagnosis.Evidence, "\n")
	testkit.ContainsAll(t, joinedEvidence, "10.128.0.2:30500/fugue-apps/example-demo@sha256:abc123", "registry.push.example/fugue-apps/example-demo@sha256:abc123")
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
	claimed, found, err := queuetest.Start(stateStore.OperationQueue(), activeOp)
	mustNoErr(t, err)
	if !found {
		t.Fatal("active deploy was not claimed")
	}
	pendingSpec := appB.Spec
	pendingOp := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, AppID: appB.ID, DesiredSpec: &pendingSpec}))(t)
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+pendingOp.ID+"/diagnosis", apiKey, nil, http.StatusOK)
	var response struct {
		Diagnosis model.OperationDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Diagnosis.ControllerLane != nil, "expected controller lane diagnosis, got %+v", response.Diagnosis)
	testkit.Requiref(t, response.Diagnosis.ControllerLane.Lane == "foreground-activate", "unexpected lane: %+v", response.Diagnosis.ControllerLane)
	testkit.Requiref(t, len(response.Diagnosis.ControllerLane.Active) == 1 && response.Diagnosis.ControllerLane.Active[0].OperationID == claimed.ID, "expected active lane occupant %s, got %+v", claimed.ID, response.Diagnosis.ControllerLane.Active)
}

func TestGetOperationDiagnosisExplainsBuilderPlacementFailure(t *testing.T) {
	stateStore, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	observedAt := time.Now().UTC().Add(-time.Hour)
	inspection := model.BuilderPlacementInspection{
		ObservedAt:    &observedAt,
		Profile:       "heavy",
		BuildStrategy: "dockerfile",
		Demand:        model.BuilderResourceSnapshot{CPUMilli: 750, MemoryBytes: 1 << 30, EphemeralBytes: 3 << 30},
		Reservations:  []model.BuilderPlacementReservationInspection{{Name: "reservation-a", NodeName: "gcp1"}},
		Locks:         []model.BuilderPlacementLockInspection{{Name: "lock-gcp1", NodeName: "gcp1", HolderIdentity: "build-demo"}},
		Nodes:         []model.BuilderPlacementNodeInspection{{NodeName: "gcp1", Eligible: false, Ready: true, Reasons: []string{"DiskPressure=True"}}, {NodeName: "gcp2", Eligible: true, Ready: true, Rank: 1}},
	}
	source := model.AppSource{Type: model.AppSourceTypeUpload, BuildStrategy: model.AppBuildStrategyDockerfile}
	spec := app.Spec
	op := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeAPIKey, RequestedByID: "tester", AppID: app.ID, DesiredSpec: &spec, DesiredSource: &source}))(t)
	op = testkit.Must(queuetest.FailCurrent(stateStore, op.ID, "select builder placement: no eligible builder nodes for profile heavy"))(t)
	testkit.NoErr(t, testkit.Err(stateStore.RecordOperationEvidence(model.OperationEvidence{TenantID: app.TenantID, AppID: app.ID, OperationID: op.ID, Type: model.OperationEvidenceTypeBuildAttempt, Source: "import_controller", Severity: "error", Confidence: "confirmed", ObservedAt: observedAt, Summary: "Build attempt rejected", PayloadVersion: 1, Payload: map[string]any{"build_attempt": model.BuilderAttemptEvidence{Attempt: 3, Outcome: "rejected"}, "builder_diagnostics": map[string]any{"builder_placement": inspection}}})))
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/diagnosis", apiKey, nil, http.StatusOK)
	var response struct {
		Diagnosis model.OperationDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Diagnosis.Category == "builder-no-eligible-nodes", "expected builder-no-eligible-nodes diagnosis, got %+v", response.Diagnosis)
	testkit.Requiref(t, response.Diagnosis.BuilderPlacement != nil, "expected builder placement inspection, got %+v", response.Diagnosis)
	testkit.Requiref(t, response.Diagnosis.BuilderPlacement.Profile == "heavy", "expected heavy builder profile, got %+v", response.Diagnosis.BuilderPlacement)
	testkit.Require(t, response.Diagnosis.BuilderPlacement.ObservedAt.Equal(observedAt), "diagnosis replaced the historical observation with current state")
	joinedEvidence := strings.Join(response.Diagnosis.Evidence, "\n")
	testkit.ContainsAll(t, joinedEvidence, "active builder reservations: reservation-a@gcp1", "active builder locks: gcp1 held by build-demo", "excluded nodes: gcp1: DiskPressure=True")
	testkit.Equal(t, diagnosisBuilderPlacementCategory("select builder placement: no eligible builder nodes: insufficient resources for profile heavy (minimum memory=536870912 bytes)"), "builder-insufficient-resources", "capacity failure mislabeled as node eligibility")
	if summary := diagnosisBuilderPlacementSummary("builder-insufficient-resources", "heavy", "dockerfile", ""); !strings.Contains(summary, "unreserved") || strings.Contains(summary, "readiness") {
		t.Fatalf("capacity failure got misleading diagnosis: %s", summary)
	}
	// A later rejection without a snapshot must never inherit an earlier retry's
	// profile, OOM floor, storage tier or node observations.
	testkit.NoErr(t, testkit.Err(stateStore.RecordOperationEvidence(model.OperationEvidence{TenantID: app.TenantID, AppID: app.ID, OperationID: op.ID, Type: model.OperationEvidenceTypeBuildAttempt, Source: "import_controller", Severity: "error", Confidence: "confirmed", Summary: "Build attempt 4 rejected", PayloadVersion: 1, Payload: map[string]any{"build_attempt": model.BuilderAttemptEvidence{Attempt: 4, Outcome: "rejected"}}})))
	recorder = performJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/diagnosis", apiKey, nil)
	response.Diagnosis = model.OperationDiagnosis{}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(response.Diagnosis.BuilderPlacement != nil || response.Diagnosis.Confidence != model.OperationEvidenceConfidenceInsufficientEvidence || len(response.Diagnosis.MissingEvidence) == 0), "later attempt inherited stale admission inputs: %+v", response.Diagnosis)
}

func TestLegacyBuilderAdmissionDiagnosisDoesNotGuessAutoProfile(t *testing.T) {
	state, server, key, app, op := setupOperationEvidenceAPITest(t)
	testkit.NoErr(t, testkit.Err(queuetest.FailCurrent(state, op.ID, "select builder placement: builder_memory_not_increased: no eligible memory allocation")))
	response := performJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/diagnosis", key, nil)
	var payload struct {
		Diagnosis model.OperationDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, response, &payload)
	testkit.Requiref(t, !(response.Code != http.StatusOK || payload.Diagnosis.BuilderPlacement != nil || payload.Diagnosis.Confidence != model.OperationEvidenceConfidenceInsufficientEvidence || len(payload.Diagnosis.MissingEvidence) == 0), "legacy failure was reconstructed from guessed config: %+v app=%s", payload, app.ID)
}

func TestOperationDiagnosisOmitsUnrelatedFailedBackup(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Backup Diagnosis Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "ops", "")
	app := testkit.Must(stateStore.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "ghcr.io/example/demo:latest", RuntimeID: "runtime_managed_shared", Replicas: 1}))(t)
	_, apiKey := mustCreateAPIKey(t, stateStore, tenant.ID, "reader", []string{"app.read"})
	backend := testkit.Must(stateStore.CreateBackupBackend(model.BackupBackend{Name: "r2", Provider: model.DataBackendProviderCloudflareR2, Bucket: "bucket", Endpoint: "https://example.r2.cloudflarestorage.com"}))(t)
	target := model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID, Database: "appdb"}
	policy := testkit.Must(stateStore.UpsertBackupPolicy(model.BackupPolicy{TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID, Name: "app-db", Target: target, BackendID: backend.ID, Enabled: true, Status: model.BackupPolicyStatusActive, Schedule: model.BackupDefaultSchedule}))(t)
	run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{PolicyID: policy.ID, TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID, Target: target, BackendID: backend.ID, Trigger: model.BackupRunTriggerManual, Status: model.BackupRunStatusFailed, ErrorCode: "pg_dump_failed", ErrorMessage: "pg_dump exited non-zero"}))(t)
	runs := testkit.Must(stateStore.ListBackupRuns(store.BackupRunFilter{AppID: app.ID, PlatformAdmin: true, Limit: 20}))(t)
	testkit.Requiref(t, !(len(runs) != 1 || runs[0].ID != run.ID), "expected failed backup run to be app-visible, got %+v", runs)
	spec := app.Spec
	op := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &spec}))(t)
	op = testkit.Must(queuetest.FailCurrent(stateStore, op.ID, "deploy failed"))(t)
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/diagnosis", apiKey, nil, http.StatusOK)
	var response struct {
		Diagnosis model.OperationDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, recorder, &response)
	joinedEvidence := strings.Join(response.Diagnosis.Evidence, "\n")
	for _, want := range []string{"backup failed", run.ID, "pg_dump_failed"} {
		testkit.Requiref(t, !(strings.Contains(joinedEvidence, want)), "unrelated backup evidence %q leaked into the diagnosis: %+v", want, response.Diagnosis)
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
