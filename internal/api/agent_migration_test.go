package api

import (
	"context"
	"encoding/json"
	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/operationqueue"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func migrationAgentFixture(t *testing.T) (*store.Store, *Server, model.App, model.Operation, string, string) {
	t.Helper()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "migration-agent")
	project := mustCreateProject(t, s, tenant.ID, "project", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "app", "", model.AppSpec{Image: "registry.example/app:v1", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID})
	mustNoErr(t, err)
	token, secret, err := s.CreateEnrollmentToken(tenant.ID, "target", time.Hour)
	mustNoErr(t, err)
	target, runtimeKey, err := s.ConsumeEnrollmentToken(secret, "target", "https://target.example", nil, "", "")
	mustNoErr(t, err)
	testkit.Require(t, !(token.ID == "" || runtimeKey == ""), "expected enrollment token and runtime key")
	desired := app.Spec
	desired.RuntimeID = target.ID
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeMigrate, AppID: app.ID, TargetRuntimeID: target.ID, DesiredSpec: &desired, RequestedByType: model.ActorTypeAPIKey, RequestedByID: "operator-test"})
	mustNoErr(t, err)
	claimed, found, err := queuetest.Claim(s.OperationQueue(), operationqueue.ForegroundActivate)
	testkit.Requiref(t, !(err != nil || !found || claimed.ID != op.ID), "claim migration operation: found=%v claimed=%+v err=%v", found, claimed, err)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	return s, server, app, claimed, target.ID, runtimeKey
}

func TestAgentMigrationCompletionRequiresEvidenceAndRecordsFailure(t *testing.T) {
	t.Parallel()
	s, server, app, op, targetID, runtimeKey := migrationAgentFixture(t)
	req := httptest.NewRequest(http.MethodPost, "/v1/agent/operations/"+op.ID+"/complete", strings.NewReader(`{"message":"done"}`))
	req.Header.Set("Authorization", "Bearer "+runtimeKey)
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)
	mustStatus(t, recorder, http.StatusConflict)
	failed, err := s.GetOperation(op.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(failed.Status != model.OperationStatusFailed || failed.AssignedRuntimeID != targetID), "invalid completion must fail assigned operation: %+v", failed)
	ledger, found, err := s.LatestAppMigrationLedger(op.ID)
	testkit.Requiref(t, !(err != nil || !found || ledger.CutoverStatus != model.AppMigrationCutoverFailed || !ledger.OldArtifactsProtected || ledger.AppID != app.ID), "expected durable failed migration ledger: found=%v ledger=%+v err=%v", found, ledger, err)
}

func TestAgentMigrationCompletionAcceptsVerifiedEvidence(t *testing.T) {
	t.Parallel()
	s, server, app, op, targetID, runtimeKey := migrationAgentFixture(t)
	testkit.NoErr(t, testkit.Err(s.UpdateRuntimeHeartbeatWithLabels(op.SourceRuntimeID, "", map[string]string{runtime.CellRuntimeLabelClusterID: "cluster-old"})), "record source cluster identity")
	testkit.NoErr(t, testkit.Err(s.UpdateRuntimeHeartbeatWithLabels(targetID, "", map[string]string{runtime.CellRuntimeLabelClusterID: "cluster-new"})), "record target cluster identity")
	ready := true
	physical := 1
	ledger := model.AppMigrationLedger{
		OldRuntimeID: op.SourceRuntimeID, NewRuntimeID: targetID,
		OldClusterID: "cluster-old", NewClusterID: "cluster-new",
		ImageRef: app.Spec.Image, ImageReplicationStatus: model.AppMigrationEvidenceVerified,
		RuntimeObjectStatus: model.AppMigrationEvidenceVerified,
		EndpointRequired:    false, EndpointStatus: model.AppMigrationEvidenceNotApplicable,
		EndpointReady: &ready, PhysicalReplicas: &physical, DesiredReplicas: app.Spec.Replicas,
		Generation: 4, ObservedGeneration: 4,
		CutoverStatus: model.AppMigrationCutoverVerified, OldArtifactsProtected: true,
		ObservedAt: time.Now().UTC(),
	}
	body, err := json.Marshal(map[string]any{"message": "migrated", "migration_ledger": ledger})
	mustNoErr(t, err)
	req := httptest.NewRequest(http.MethodPost, "/v1/agent/operations/"+op.ID+"/complete", strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer "+runtimeKey)
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)
	mustStatus(t, recorder, http.StatusOK)
	completed, err := s.GetOperation(op.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, completed.Status == model.OperationStatusCompleted, "verified migration did not complete: %+v", completed)
	latest, found, err := s.LatestAppMigrationLedger(op.ID)
	testkit.Requiref(t, !(err != nil || !found || latest.CutoverStatus != model.AppMigrationCutoverVerified || latest.NewClusterID != "cluster-new"), "expected verified migration ledger: found=%v ledger=%+v err=%v", found, latest, err)
}

func TestAgentMigrationCompletionRejectsMismatchedSourceCluster(t *testing.T) {
	t.Parallel()
	s, server, app, op, targetID, runtimeKey := migrationAgentFixture(t)
	testkit.NoErr(t, testkit.Err(s.UpdateRuntimeHeartbeatWithLabels(op.SourceRuntimeID, "", map[string]string{runtime.CellRuntimeLabelClusterID: "cluster-old-authoritative"})), "record source cluster identity")
	testkit.NoErr(t, testkit.Err(s.UpdateRuntimeHeartbeatWithLabels(targetID, "", map[string]string{runtime.CellRuntimeLabelClusterID: "cluster-new"})), "record target cluster identity")
	physical := 1
	ledger := model.AppMigrationLedger{OldRuntimeID: op.SourceRuntimeID, NewRuntimeID: targetID, OldClusterID: "cluster-old-forged", NewClusterID: "cluster-new", ImageRef: app.Spec.Image, ImageReplicationStatus: model.AppMigrationEvidenceVerified, RuntimeObjectStatus: model.AppMigrationEvidenceVerified, EndpointRequired: false, EndpointStatus: model.AppMigrationEvidenceNotApplicable, PhysicalReplicas: &physical, DesiredReplicas: app.Spec.Replicas, Generation: 4, ObservedGeneration: 4, CutoverStatus: model.AppMigrationCutoverVerified, OldArtifactsProtected: true, ObservedAt: time.Now().UTC()}
	body, err := json.Marshal(map[string]any{"message": "migrated", "migration_ledger": ledger})
	mustNoErr(t, err)
	req := httptest.NewRequest(http.MethodPost, "/v1/agent/operations/"+op.ID+"/complete", strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer "+runtimeKey)
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)
	testkit.Requiref(t, !(recorder.Code != http.StatusConflict || !strings.Contains(recorder.Body.String(), "source cluster identity")), "forged source cluster status=%d body=%s", recorder.Code, recorder.Body.String())
	failed, err := s.GetOperation(op.ID)
	testkit.Requiref(t, !(err != nil || failed.Status != model.OperationStatusFailed), "forged source cluster must fail the migration: op=%+v err=%v", failed, err)
}

func TestAgentMigrationTaskDoesNotUseTargetObservationAsSourceCluster(t *testing.T) {
	t.Parallel()
	_, server, app, op, _, _ := migrationAgentFixture(t)
	now := time.Now().UTC()
	server.managedAppStatusCache.SetApp(managedAppStatusCacheKey(app), managedAppStatusCacheEntry{OK: true, Found: true, ClusterID: "cluster-target", RefreshedAt: now, ExpiresAt: now.Add(time.Minute)})
	testkit.Equal(t, server.sourceClusterIDForAgentTask(context.Background(), op), "", "target-side observation was reused as source cluster identity")
}
